from django.views.generic import TemplateView
from django.db.models import Max
from ..mixins import MaintenanceModeMixin
from ..models import DataStatus, OrgSubmissionCache, Organisation
from ..utils import get_organisation_data
from datetime import date
import json
from django.utils.safestring import mark_safe
from datetime import datetime
from collections import defaultdict

ORGANISATION_NOTES = {
    "RM3": {
        "text": (
            "Pennine Acute Hospitals NHS Trust (RW6) split between Northern Care Alliance "
            "NHS Foundation Trust (RM3) and Manchester University NHS Foundation Trust (R0A) "
            "in 2021. Because SCMD is reported at trust level, we are unable to disaggregate "
            "usage across these trusts. We therefore map all data for Pennine Acute (RW6) to "
            "a single successor, Northern Care Alliance (RM3)."
        ),
        "faq_anchor": "how-are-nhs-trust-mergers-and-splits-handled",
    },
    "R0A": {
        "text": (
            "North Manchester General Hospital transferred from Pennine Acute Hospitals NHS "
            "Trust (RW6) to this trust in April 2021, with the remaining Pennine Acute sites "
            "transferring to Northern Care Alliance NHS Foundation Trust (RM3). Because SCMD "
            "is reported at trust level, we are unable to disaggregate usage across these "
            "trusts. We therefore map all data for Pennine Acute (RW6) to a single successor, "
            "Northern Care Alliance (RM3)."
        ),
        "faq_anchor": "how-are-nhs-trust-mergers-and-splits-handled",
    },
}


class SubmissionHistoryView(MaintenanceModeMixin, TemplateView):
    template_name = 'submission_history.html'

    def get_context_data(self, **kwargs):
        context = super().get_context_data(**kwargs)
        
        shared_org_data = get_organisation_data()
        
        all_orgs = Organisation.objects.select_related('successor', 'region', 'icb', 'trust_type').values(
            'ods_code', 'ods_name', 'successor__ods_name', 'region__name', 'region__code', 'icb__name', 'icb__code', 'trust_type__name'
        ).order_by('ods_name')
        
        org_data_template = defaultdict(lambda: {
            'successor': None,
            'submissions': {},
            'predecessors': [],
            'ods_code': None,
            'region': None,
            'region_code': None,
            'icb': None,
            'icb_code': None,
            'trust_type': None
        })

        for org in all_orgs:
            name = org['ods_name']
            code = org['ods_code']
            successor_name = org['successor__ods_name']
            region = org['region__name']
            region_code = org['region__code']
            icb = org['icb__name']
            icb_code = org['icb__code']
            
            org_data_template[name]['ods_code'] = code
            org_data_template[name]['successor'] = successor_name
            org_data_template[name]['region'] = region
            org_data_template[name]['region_code'] = region_code
            org_data_template[name]['icb'] = icb
            org_data_template[name]['icb_code'] = icb_code
            org_data_template[name]['trust_type'] = org.get('trust_type__name')

            if successor_name:
                org_data_template[successor_name]['predecessors'].append(name)

        # Get latest dates for each file type
        latest_dates = {}
        for file_type in ['final']:
            latest = DataStatus.objects.filter(
                file_type=file_type
            ).aggregate(
                latest_date=Max('year_month')
            )['latest_date']
            if latest:
                latest_dates[file_type] = latest.strftime("%B %Y")
            else:
                latest_dates[file_type] = None
        
        context['latest_dates'] = json.dumps(latest_dates)

        org_data = org_data_template
        all_dates = set()
        
        for cache in OrgSubmissionCache.objects.select_related('organisation', 'successor').order_by('organisation__ods_name', 'month'):
            org_name = cache.organisation.ods_name
            month_str = cache.month.isoformat() if isinstance(cache.month, date) else str(cache.month)
            org_data[org_name]['submissions'][month_str] = {
                'has_submitted': cache.has_submitted,
                'vmp_count': cache.vmp_count or 0
            }
            all_dates.add(month_str)

        restructured_data = []
        processed_orgs = set()

        def build_org_hierarchy(org_name):
            ods_code = org_data[org_name]['ods_code']
            org_entry = {
                'name': org_name,
                'ods_code': ods_code,
                'data': org_data[org_name]['submissions'],
                'predecessors': []
            }
            if ods_code in ORGANISATION_NOTES:
                org_entry['note'] = ORGANISATION_NOTES[ods_code]
            processed_orgs.add(org_name)

            # Sort predecessors to ensure consistent ordering
            sorted_predecessors = sorted(org_data[org_name]['predecessors'])
            for pred in sorted_predecessors:
                if pred not in processed_orgs:
                    org_entry['predecessors'].append(build_org_hierarchy(pred))

            return org_entry

        # Process current organisations (those without successors) first
        current_orgs = sorted([org for org, data in org_data.items() if not data['successor']])
        for org in current_orgs:
            if org not in processed_orgs:
                restructured_data.append(build_org_hierarchy(org))

        # Process any remaining organisations
        for org in sorted(org_data.keys()):
            if org not in processed_orgs:
                restructured_data.append(build_org_hierarchy(org))

        latest_date = max(all_dates) if all_dates else None
        for org_entry in restructured_data:
            org_entry['latest_submission'] = org_entry['data'].get(latest_date, False)

        def assign_region_icb(org_entry):
            org_name = org_entry['name']
            if org_name in org_data:
                org_info = org_data[org_name]
                if org_info['successor']:
                    # Use successor's region/ICB/trust_type if this org has a successor
                    successor_info = org_data.get(org_info['successor'], {})
                    org_entry['region'] = successor_info.get('region', org_info.get('region'))
                    org_entry['region_code'] = successor_info.get('region_code', org_info.get('region_code'))
                    org_entry['icb'] = successor_info.get('icb', org_info.get('icb'))
                    org_entry['icb_code'] = successor_info.get('icb_code', org_info.get('icb_code'))
                    org_entry['trust_type'] = successor_info.get('trust_type', org_info.get('trust_type'))
                else:
                    # Use own region/ICB/trust_type
                    org_entry['region'] = org_info.get('region')
                    org_entry['region_code'] = org_info.get('region_code')
                    org_entry['icb'] = org_info.get('icb')
                    org_entry['icb_code'] = org_info.get('icb_code')
                    org_entry['trust_type'] = org_info.get('trust_type')

            for pred in org_entry.get('predecessors', []):
                assign_region_icb(pred)

        for org_entry in restructured_data:
            assign_region_icb(org_entry)

        def collect_trust_types(org_entry, out):
            if org_entry.get('trust_type'):
                out[org_entry['name']] = org_entry['trust_type']
            for pred in org_entry.get('predecessors', []):
                collect_trust_types(pred, out)

        trust_types = {}
        for org_entry in restructured_data:
            collect_trust_types(org_entry, trust_types)

        org_data_payload = {
            'organisations': restructured_data,
            'org_codes': shared_org_data['org_codes'],
            'trust_types': trust_types,
            'org_regions': shared_org_data.get('org_regions', {}),
            'org_icbs': shared_org_data.get('org_icbs', {}),
            'regions_hierarchy': shared_org_data.get('regions_hierarchy', []),
            'org_cancer_alliances': shared_org_data.get('org_cancer_alliances', {}),
            'org_shelford_group': shared_org_data.get('org_shelford_group', {}),
            'cancer_alliances': shared_org_data.get('cancer_alliances', []),
        }
        context['org_data_json'] = mark_safe(json.dumps(org_data_payload))

        if all_dates:
            earliest_date = min(all_dates)
            latest_date = max(all_dates)
            
            context['earliest_date'] = datetime.strptime(earliest_date, "%Y-%m-%d").strftime("%B %Y")
            context['latest_date'] = datetime.strptime(latest_date, "%Y-%m-%d").strftime("%B %Y")
        else:
            context['earliest_date'] = None
            context['latest_date'] = None

        return context
