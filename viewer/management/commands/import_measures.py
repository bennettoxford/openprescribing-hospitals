import math
import re
import yaml
from pathlib import Path
from django.core.management.base import BaseCommand
from django.utils.text import slugify
from viewer.models import Measure, MeasureGroup, MeasureTag, MeasureAnnotation
from viewer.measure_denominators import EXTERNAL_DENOMINATOR_TYPES
from schema import Schema, And, Optional, SchemaError, Or
from datetime import datetime, timedelta, date

class Command(BaseCommand):
    help = 'Import measures from YAML definition files'

    def add_arguments(self, parser):
        parser.add_argument('folder_name', nargs='?', type=str, help='Optional specific measure folder to import')

    def handle(self, *args, **kwargs):
        measures_dir = Path(__file__).parent.parent.parent / 'measures'
        group_names, flagships = _import_measure_group_files(
            measures_dir.parent / 'measure_groups',
            self,
        )
        folder_name = kwargs.get('folder_name')
        self._import_measure_folders(measures_dir, folder_name, group_names)
        _apply_flagship_measures(flagships, self)

    def _import_measure_folders(self, measures_dir, folder_name, group_names):
        if folder_name:
            if folder_name != slugify(folder_name):
                self.stdout.write(
                    self.style.ERROR(f'Invalid folder name: {folder_name}. Must be a valid slug (lowercase letters, numbers, and hyphens only)')
                )
                return

            measure_dirs = [measures_dir / folder_name]
            if not measure_dirs[0].exists():
                self.stdout.write(
                    self.style.ERROR(f'Measure folder not found: {folder_name}')
                )
                return
        else:
            measure_dirs = [d for d in measures_dir.glob('*/') if d.is_dir()]

        for measure_dir in measure_dirs:
            yaml_file = measure_dir / 'definition.yaml'
            if not yaml_file.exists():
                self.stdout.write(
                    self.style.WARNING(f'No definition.yaml found in {measure_dir}')
                )
                continue
                            
            try:
                with open(yaml_file, 'r', encoding='utf-8') as f:
                    data = yaml.safe_load(f)
            except yaml.YAMLError as e:
                self.stdout.write(
                    self.style.ERROR(f'Invalid YAML in {yaml_file}: {str(e)}')
                )
                continue
                
            try:
                validate_measure_yaml(data, group_names)
                tags = data.get('tags', [])
                tag_objects = validate_measure_tags(tags)
                
            except (ValueError, SchemaError) as e:
                self.stdout.write(
                    self.style.ERROR(f'Invalid measure definition in {yaml_file}: {str(e)}')
                )
                continue
                
            measure, created = Measure.objects.update_or_create(
                slug=data.get('slug', measure_dir.name),
                defaults={
                    'name': data['name'],
                    'short_name': data['short_name'],
                    'description': data['description'],
                    'short_description': data.get('short_description'),
                    'why_it_matters': data['why_it_matters'],
                    'how_is_it_calculated': data['how_is_it_calculated'],
                    'quantity_type': data.get('quantity_type', 'dose'),
                    'authored_by': data.get('authored_by', None),
                    'checked_by': data.get('checked_by', None),
                    'date_reviewed': data.get('date_reviewed', None),
                    'next_review': data.get('next_review', None),
                    'first_published': data.get('first_published', None),
                    'status': data.get('status', 'in_development'),
                    'archive_date': data.get('archive_date', None),
                    'archive_description': data.get('archive_description', None),
                    'default_view_mode': data.get('default_view_mode', 'trust'),
                    'lower_is_better': data.get('lower_is_better', None),
                    'denominator_type': data.get('denominator') or None,
                    'y_axis_label': data.get('y_axis_label') or None,
                    'changelog': data.get('changelog') or None,
                    'measure_group': _resolve_measure_group(data.get('measure_group')),
                }
            )
            
            measure.tags.set(tag_objects)
            
            self._handle_annotations(measure, data.get('annotations', []))
            
            action = 'Created' if created else 'Updated'
            self.stdout.write(
                self.style.SUCCESS(f'{action} measure: {measure.name} ({measure.slug})')
            )

    def _handle_annotations(self, measure, annotations_data):
        MeasureAnnotation.objects.filter(measure=measure).delete()
        
        for annotation_data in annotations_data:
            MeasureAnnotation.objects.create(
                measure=measure,
                date=annotation_data.get('date'),
                value=annotation_data.get('value'),
                label=annotation_data['label'],
                description=annotation_data.get('description', ''),
                colour=annotation_data['colour'],
            )

_CHANGELOG_LINE = re.compile(r"^- (\d{4}-\d{2}-\d{2}): \S.*$")


def validate_changelog(value):
    if not value.strip():
        return False
    for line in value.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        match = _CHANGELOG_LINE.match(stripped)
        if match is None or not validate_date_format(match.group(1)):
            return False
    return True


def validate_date_format(date_val):
    if date_val == '':
        return True
    if isinstance(date_val, date):
        return True
    if isinstance(date_val, str):
        try:
            datetime.strptime(date_val, '%Y-%m-%d')
            return True
        except ValueError:
            return False
    return False

def validate_review_dates(data):
    # Skip validation if either field is missing
    
    if 'date_reviewed' not in data or 'next_review' not in data:
        return True
    
    # Skip validation if either field is empty
    if not data.get('date_reviewed') or not data.get('next_review'):
        return True
        
    try:
        def to_datetime(val):
            if isinstance(val, date):
                return datetime.combine(val, datetime.min.time())
            return datetime.strptime(val, '%Y-%m-%d')

        reviewed = to_datetime(data['date_reviewed'])
        next_review = to_datetime(data['next_review'])
        
        if next_review <= reviewed:
            raise ValueError("next_review must be after date_reviewed")
            
        # should review within 1 year
        now = datetime.now()
        one_year = timedelta(days=365)
        
        if reviewed < now - one_year or reviewed > now + one_year:
            raise ValueError("date_reviewed must be within ±1 year of current date")
            
        if next_review < now - one_year or next_review > now + one_year:
            raise ValueError("next_review must be within ±1 year of current date")
            
        return True
    except ValueError as e:
        return str(e)

def _clean_measure_group(value):
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    return cleaned or None


def _measure_group_is_valid(value):
    if not isinstance(value, str):
        return False
    cleaned = value.strip()
    if not cleaned or len(cleaned) > 255:
        return False
    return bool(slugify(cleaned))


def _flagship_slug_is_valid(value):
    if not isinstance(value, str):
        return False
    cleaned = value.strip()
    return bool(cleaned) and cleaned == slugify(cleaned) and len(cleaned) <= 255


def _import_measure_group_files(groups_dir, command):
    """Save every group file. Return group names and the flagship slug for each group."""
    names = set()
    flagships = {}
    if not groups_dir.is_dir():
        return names, flagships
    for yaml_file in sorted(groups_dir.glob('*.yaml')):
        try:
            with open(yaml_file, 'r', encoding='utf-8') as handle:
                data = yaml.safe_load(handle)
            _validate_measure_group_yaml(data)
        except (yaml.YAMLError, SchemaError) as error:
            command.stdout.write(
                command.style.ERROR(f'Invalid measure group in {yaml_file}: {error}')
            )
            continue
        name = data['name'].strip()
        description = (data.get('description') or '').strip()
        group, created = MeasureGroup.objects.update_or_create(
            slug=slugify(name),
            defaults={'name': name, 'description': description},
        )
        names.add(group.name)
        flagships[group.slug] = data.get('flagship') or None
        action = 'Created' if created else 'Updated'
        command.stdout.write(
            command.style.SUCCESS(f'{action} measure group: {group.name}')
        )
    return names, flagships


def _apply_flagship_measures(flagships, command):
    for group_slug, measure_slug in flagships.items():
        group = MeasureGroup.objects.get(slug=group_slug)
        if not measure_slug:
            _set_flagship_measure(group, None)
            continue
        measure = Measure.objects.filter(slug=measure_slug).first()
        if measure is None:
            command.stdout.write(command.style.WARNING(
                f'Flagship measure "{measure_slug}" for group "{group.name}" does not exist'
            ))
            _set_flagship_measure(group, None)
            continue
        if measure.measure_group_id != group.id:
            command.stdout.write(command.style.ERROR(
                f'Flagship measure "{measure_slug}" is not in group "{group.name}"'
            ))
            _set_flagship_measure(group, None)
            continue
        _set_flagship_measure(group, measure)


def _set_flagship_measure(group, measure):
    measure_id = measure.id if measure is not None else None
    if group.flagship_measure_id == measure_id:
        return
    group.flagship_measure = measure
    group.save(update_fields=['flagship_measure'])


def _validate_measure_group_yaml(data):
    schema = Schema({
        'name': And(
            str,
            lambda value: _measure_group_is_valid(value),
            error='name must be a measure group name of 1 to 255 characters',
        ),
        Optional('description'): And(str, error='description must be a string'),
        Optional('flagship'): Or(
            None,
            And(
                str,
                lambda value: _flagship_slug_is_valid(value),
                error='flagship must be a measure slug',
            ),
        ),
    })
    schema.validate(data)


def _resolve_measure_group(value):
    """Return the saved group for a name. Do not create a group here."""
    name = _clean_measure_group(value)
    if not name:
        return None
    return MeasureGroup.objects.filter(slug=slugify(name)).first()


def _check_measure_group_is_defined(value, group_names):
    if group_names is None:
        return
    name = _clean_measure_group(value)
    if not name:
        return
    if name not in group_names:
        allowed = ', '.join(sorted(group_names)) or 'no measure groups are defined'
        raise SchemaError(f'measure_group must be one of: {allowed}')


_HEX_COLOUR = re.compile(r"^#[0-9a-fA-F]{6}$")


def validate_annotations(annotations):
    for index, annotation in enumerate(annotations or [], start=1):
        label = annotation.get('label')
        if not isinstance(label, str) or not label.strip():
            raise SchemaError(f'Annotation {index} must have a non-empty string label')

        ann_date = annotation.get('date')
        ann_value = annotation.get('value')
        if (ann_date is None) == (ann_value is None):
            raise SchemaError(
                f'Annotation {index} must set exactly one of date (vertical line) '
                'or value (horizontal line)'
            )
        if ann_date is not None and (ann_date == '' or not validate_date_format(ann_date)):
            raise SchemaError(f'Annotation {index} date must be in format YYYY-MM-DD')
        if ann_value is not None and (
            isinstance(ann_value, bool)
            or not isinstance(ann_value, (int, float))
            or not math.isfinite(ann_value)
        ):
            raise SchemaError(f'Annotation {index} value must be a number')

        description = annotation.get('description')
        if description is not None and not isinstance(description, str):
            raise SchemaError(f'Annotation {index} description must be a string')

        colour = annotation.get('colour')
        if not isinstance(colour, str) or not _HEX_COLOUR.match(colour):
            raise SchemaError(
                f'Annotation {index} colour must be a 6-digit hex code (e.g. #1F2937)'
            )


def validate_measure_yaml(data, group_names=None):
    schema = Schema({
        'name': And(str),
        'short_name': And(str),
        'description': And(str),
        'why_it_matters': And(str),
        'how_is_it_calculated': And(str),
        'tags': And(list, lambda tags: all(isinstance(t, str) for t in tags), 
                 lambda tags: len(tags) >= 1,
                 error='Tags must be a non-empty list of strings'),
        'quantity_type': And(str, lambda qt: qt in ['scmd', 'dose', 'ingredient', 'ddd', 'indicative_cost'],
                           error='quantity_type must be one of: scmd, dose, ingredient, ddd, indicative_cost'),
        Optional('authored_by'): And(str),
        Optional('checked_by'): And(str),
        Optional('date_reviewed'): And(
            Or(str, date), 
            validate_date_format,
            error='date_reviewed must be in format YYYY-MM-DD or a valid date object'
        ),
        Optional('next_review'): And(
            Or(str, date), 
            validate_date_format,
            error='next_review must be in format YYYY-MM-DD or a valid date object'
        ),
        Optional('first_published'): And(
            Or(str, date), 
            validate_date_format,
            error='first_published must be in format YYYY-MM-DD or a valid date object'
        ),
        Optional('status'): And(
            str,
            lambda status: status in [choice[0] for choice in Measure.STATUS_CHOICES],
            error='status must be one of: in_development, preview, published, archived'
        ),
        Optional('archive_date'): And(
            Or(str, date),
            validate_date_format,
            error='archive_date must be in format YYYY-MM-DD or a valid date object'
        ),
        Optional('archive_description'): And(str),
        Optional('default_view_mode'): And(
            str,
            lambda mode: mode in [choice[0] for choice in Measure.VIEW_MODE_CHOICES],
            error='default_view_mode must be one of: trust, icb, region, national'
        ),
        Optional('lower_is_better'): Or(bool, None, error='lower_is_better must be true, false, or null'),
        Optional('denominator'): And(
            str,
            lambda d: d in EXTERNAL_DENOMINATOR_TYPES,
            error=(
                "denominator must be one of: "
                f"{', '.join(EXTERNAL_DENOMINATOR_TYPES)}"
            ),
        ),
        Optional('y_axis_label'): And(str, error='y_axis_label must be a string'),
        Optional('changelog'): And(
            str,
            validate_changelog,
            error='changelog entries must use "- YYYY-MM-DD: description"',
        ),
        Optional('short_description'): And(str, error='short_description must be a string'),
        Optional('measure_group'): Or(
            None,
            And(
                str,
                lambda value: _measure_group_is_valid(value),
                error='measure_group must be a name of 1 to 255 characters',
            ),
        ),
        Optional('annotations'): And(
            list,
            lambda annotations: all(isinstance(a, dict) for a in annotations),
            error='annotations must be a list of dictionaries'
        )
    })
    
    schema.validate(data)
    _check_measure_group_is_defined(data.get('measure_group'), group_names)
    validate_annotations(data.get('annotations'))

    if data.get('status') == 'archived':
        if not data.get('archive_date'):
            raise SchemaError('archive_date is required when status is archived')
        if not data.get('archive_description') or not str(data.get('archive_description')).strip():
            raise SchemaError('archive_description is required when status is archived')
    
    date_validation = validate_review_dates(data)
    if date_validation is not True:
        raise SchemaError(date_validation)

MEASURE_TAG_DEFINITIONS = {
    'Safety': {
        'description': 'This measure supports medicines safety work to reduce risk and minimise mistakes in hospitals.',
        'colour': '#F44336'
    },
    'Antimicrobial stewardship': {
        'description': 'This measure supports work to promote antimicrobial stewardship in hospitals.',
        'colour': '#009688'
    },
    'Low value prescribing': {
        'description': 'This measure supports work to reduce low value prescribing in hospitals.',
        'colour': '#9C27B0'
    },
    'Value': {
        'description': 'This measure supports cost saving work in hospitals.',
        'colour': '#2196F3'
    },
    'Greener NHS': {
        'description': 'This measure supports work to reduce the impact of medicines issued in hospitals on the overall environmental impact of the NHS.',
        'colour': '#4CAF50'
    },
    'Efficiency': {
        'description': 'This measure supports work to improve efficiency in hospitals.',
        'colour': '#FF9800'
    },
    'Cancer': {
        'description': 'This measure focuses on medicines used for the treatment of cancer.',
        'colour': '#3F51B5'
    },
    'Antithrombotic stewardship': {
        'description': 'This measure supports work to promote antithrombotic stewardship in hospitals.',
        'colour': '#795548'
    },
    'Ready-to-administer': {
        'description': 'This measure supports work to promote the use of ready-to-administer products.',
        'colour': '#FF5722'
    }
}


def validate_measure_tags(tags):
    """Validate and create measure tags if they don't exist."""
    existing_tags = set(MeasureTag.objects.values_list('name', flat=True))
    missing_tags = [tag for tag in tags if tag not in existing_tags]
    
    if missing_tags:
        for tag_name in missing_tags:
            if tag_name in MEASURE_TAG_DEFINITIONS:
                tag_def = MEASURE_TAG_DEFINITIONS[tag_name]
                MeasureTag.objects.create(
                    name=tag_name,
                    description=tag_def['description'],
                    colour=tag_def['colour']
                )
                   
    return MeasureTag.objects.filter(name__in=tags) 
