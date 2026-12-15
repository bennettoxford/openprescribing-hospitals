import pytest
from datetime import date, datetime, timedelta
from django.core.management import call_command
from viewer.models import Measure, MeasureAnnotation, MeasureGroup, MeasureTag
from viewer.management.commands.import_measures import (
    validate_measure_yaml,
    validate_measure_tags,
    validate_date_format,
    validate_review_dates
)
from schema import SchemaError
from unittest.mock import patch

@pytest.fixture
def measure_tags():
    tags = ['test-tag-1', 'test-tag-2', 'test-tag-3']
    for tag in tags:
        MeasureTag.objects.create(name=tag)
    return tags

@pytest.fixture
def valid_measure_data():
    today = datetime.now().date()
    return {
        'name': 'Test Measure',
        'short_name': 'TEST',
        'description': 'Test description',
        'why_it_matters': 'Test why it matters',
        'how_is_it_calculated': 'Test calculation method',
        'tags': ['test-tag-1', 'test-tag-2'],
        'quantity_type': 'dose',
        'authored_by': 'Test Author',
        'checked_by': 'Test Checker',
        'date_reviewed': today.strftime('%Y-%m-%d'),
        'next_review': (today + timedelta(days=180)).strftime('%Y-%m-%d'),
        'status': 'in_development'
    }

@pytest.mark.django_db()
class TestImportMeasures:
    def test_validate_measure_yaml_valid(self, valid_measure_data):
        validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_invalid_quantity_type(self, valid_measure_data):
        valid_measure_data['quantity_type'] = 'invalid'
        with pytest.raises(SchemaError):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_valid_default_view_mode(self, valid_measure_data):
        valid_measure_data['default_view_mode'] = 'icb'
        validate_measure_yaml(valid_measure_data)

    def test_validate_yaml_invalid_external_denominator(self, valid_measure_data):
        valid_measure_data['denominator'] = '1000_bed_days'
        with pytest.raises(SchemaError):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_valid_short_description(self, valid_measure_data):
        valid_measure_data['short_description'] = 'Brief list view text'
        validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_valid_y_axis_label(self, valid_measure_data):
        valid_measure_data['y_axis_label'] = 'Units prescribed'
        validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_valid_changelog(self, valid_measure_data):
        valid_measure_data['changelog'] = (
            '- 2025-05-07: First published\n'
            '- 2026-10-20: Updated to exclude Trixeo inhaler from numerator '
            'as this has low carbon propellant HFO-1234ze(E)\n'
        )
        validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_invalid_changelog_line(self, valid_measure_data):
        valid_measure_data['changelog'] = 'First published on 2025-05-07'
        with pytest.raises(SchemaError, match='YYYY-MM-DD'):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_invalid_changelog_date(self, valid_measure_data):
        valid_measure_data['changelog'] = '- 2025-13-07: First published'
        with pytest.raises(SchemaError, match='YYYY-MM-DD'):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_invalid_default_view_mode(self, valid_measure_data):
        valid_measure_data['default_view_mode'] = 'invalid_mode'
        with pytest.raises(SchemaError):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_missing_required_field(self, valid_measure_data):
        del valid_measure_data['name']
        with pytest.raises(SchemaError):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_tags_valid(self, measure_tags):
        result = validate_measure_tags(['test-tag-1', 'test-tag-2'])
        assert result.count() == 2
        tag_names = set(result.values_list('name', flat=True))
        assert tag_names == {'test-tag-1', 'test-tag-2'}

    def test_validate_measure_tags_invalid(self, measure_tags):
        result = validate_measure_tags(['non-existent-tag'])
        assert result.count() == 0

    @pytest.mark.django_db
    def test_validate_measure_tags_auto_create(self):
        assert not MeasureTag.objects.filter(name='Safety').exists()
        
        result = validate_measure_tags(['Safety'])
        assert result.count() == 1
        
        safety_tag = MeasureTag.objects.get(name='Safety')
        assert safety_tag.description == 'This measure supports medicines safety work to reduce risk and minimise mistakes in hospitals.'
        assert safety_tag.colour == '#F44336'


    def test_validate_date_format_valid(self):
        assert validate_date_format('2024-01-01')
        assert validate_date_format(date(2024, 1, 1))
        assert validate_date_format('')

    def test_validate_date_format_invalid(self):
        assert not validate_date_format('2024/01/01')
        assert not validate_date_format('invalid-date')

    def test_validate_review_dates_valid(self):
        today = datetime.now().date()
        data = {
            'date_reviewed': today.strftime('%Y-%m-%d'),
            'next_review': (today + timedelta(days=180)).strftime('%Y-%m-%d')
        }
        assert validate_review_dates(data) is True

    def test_validate_review_dates_invalid_order(self):
        data = {
            'date_reviewed': '2024-12-31',
            'next_review': '2024-01-01'
        }
        assert isinstance(validate_review_dates(data), str)

    @pytest.mark.django_db
    def test_command_creates_measure(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        
        yaml_content = f"""
name: Test Measure
short_name: test-measure
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1', 'test-tag-2']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
default_view_mode: icb
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure')

        measure = Measure.objects.get(short_name='test-measure')
        assert measure.name == 'Test Measure'
        assert measure.default_view_mode == 'icb'
        assert measure.changelog is None
        assert set(measure.tags.values_list('name', flat=True)) == {'test-tag-1', 'test-tag-2'}

    @pytest.mark.django_db
    def test_command_creates_measure_with_default_view_mode(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure-default'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        
        yaml_content = f"""
name: Test Measure Default
short_name: test-measure-default
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure-default')

        measure = Measure.objects.get(short_name='test-measure-default')
        assert measure.name == 'Test Measure Default'
        assert measure.default_view_mode == 'trust'  # Should use default value

    @pytest.mark.django_db
    def test_command_imports_short_description_when_present(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure-short'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')

        yaml_content = f"""
name: Test Measure Short
short_name: test-measure-short
short_description: Brief summary for list view
description: Full description text
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure-short')

        measure = Measure.objects.get(short_name='test-measure-short')
        assert measure.short_description == 'Brief summary for list view'
        assert measure.description == 'Full description text'

    @pytest.mark.django_db
    def test_command_imports_changelog_when_present(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure-changelog'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        changelog = (
            '- 2025-05-07: First published\n'
            '- 2026-10-20: Updated to exclude Trixeo inhaler from numerator\n'
        )

        yaml_content = f"""
name: Test Measure Changelog
short_name: test-measure-changelog
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
changelog: |
  - 2025-05-07: First published
  - 2026-10-20: Updated to exclude Trixeo inhaler from numerator
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure-changelog')

        measure = Measure.objects.get(short_name='test-measure-changelog')
        assert measure.changelog == changelog

    @pytest.mark.django_db
    def test_command_rejects_invalid_changelog(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure-bad-changelog'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')

        yaml_content = f"""
name: Test Measure Bad Changelog
short_name: test-measure-bad-changelog
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
changelog: |
  Updated the numerator
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure-bad-changelog')

        assert not Measure.objects.filter(short_name='test-measure-bad-changelog').exists()

    @pytest.mark.django_db
    def test_command_imports_y_axis_label_when_present(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'test-measure-y-axis'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')

        yaml_content = f"""
name: Test Measure Y Axis
short_name: test-measure-y-axis
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
y_axis_label: Custom axis label
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'test-measure-y-axis')

        measure = Measure.objects.get(short_name='test-measure-y-axis')
        assert measure.y_axis_label == 'Custom axis label'

    @pytest.mark.django_db
    def test_command_invalid_folder_name(self, capsys):
        call_command('import_measures', 'Invalid Folder Name')
        captured = capsys.readouterr()
        assert "Invalid folder name" in captured.out

    def test_validate_measure_yaml_archived_requires_date_and_description(self, valid_measure_data):
        valid_measure_data['status'] = 'archived'
        valid_measure_data['archive_date'] = '2025-03-10'
        valid_measure_data['archive_description'] = 'Superseded by new guidance'
        validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_archived_missing_date_fails(self, valid_measure_data):
        valid_measure_data['status'] = 'archived'
        valid_measure_data['archive_description'] = 'Reason for archiving'
        with pytest.raises(SchemaError, match='archive_date'):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_archived_missing_description_fails(self, valid_measure_data):
        valid_measure_data['status'] = 'archived'
        valid_measure_data['archive_date'] = '2025-03-10'
        with pytest.raises(SchemaError, match='archive_description'):
            validate_measure_yaml(valid_measure_data)

    def test_validate_measure_yaml_archived_empty_description_fails(self, valid_measure_data):
        valid_measure_data['status'] = 'archived'
        valid_measure_data['archive_date'] = '2025-03-10'
        valid_measure_data['archive_description'] = '   '
        with pytest.raises(SchemaError, match='archive_description'):
            validate_measure_yaml(valid_measure_data)

    @pytest.mark.django_db
    def test_command_creates_archived_measure(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()

        test_measure_dir = measures_dir / 'archived-measure'
        test_measure_dir.mkdir()

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')

        yaml_content = f"""
name: Archived Test Measure
short_name: archived-measure
description: Test archived measure
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: archived
archive_date: 2025-03-10
archive_description: |
    This measure was archived because the underlying guidance has been superseded.
"""
        (test_measure_dir / 'definition.yaml').write_text(yaml_content)
        (test_measure_dir / 'vmps.sql').write_text('')

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'archived-measure')

        measure = Measure.objects.get(slug='archived-measure')
        assert measure.status == 'archived'
        assert measure.archive_date == date(2025, 3, 10)
        assert 'superseded' in measure.archive_description

    def test_validate_measure_yaml_blank_measure_group_fails(self, valid_measure_data):
        valid_measure_data['measure_group'] = '   '
        with pytest.raises(SchemaError, match='measure_group'):
            validate_measure_yaml(valid_measure_data)

    @pytest.mark.django_db
    def test_command_imports_and_clears_measure_group(self, tmp_path, measure_tags):
        groups_dir = tmp_path / 'measure_groups'
        groups_dir.mkdir()
        (groups_dir / 'pre-filled-syringes.yaml').write_text(
            'name: Pre-filled syringes\n'
            'description: Ready-to-use syringes for the same medicine.\n'
        )
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'grouped-measure'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        yaml_with_group = f"""
name: Grouped Test Measure
short_name: grouped-measure
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
measure_group: Pre-filled syringes
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
"""
        yaml_without_group = yaml_with_group.replace(
            'measure_group: Pre-filled syringes\n',
            '',
        )

        def import_yaml(content):
            (test_measure_dir / 'definition.yaml').write_text(content)
            with patch('viewer.management.commands.import_measures.Path') as mock_path:
                mock_path.return_value.parent.parent.parent = tmp_path
                call_command('import_measures', 'grouped-measure')

        import_yaml(yaml_with_group)
        measure = Measure.objects.get(slug='grouped-measure')
        assert measure.measure_group.name == 'Pre-filled syringes'

        import_yaml(yaml_without_group)
        measure.refresh_from_db()
        assert measure.measure_group is None

    @pytest.mark.django_db
    def test_command_imports_measure_group_description(self, tmp_path, measure_tags):
        groups_dir = tmp_path / 'measure_groups'
        groups_dir.mkdir()
        (groups_dir / 'pre-filled-syringes.yaml').write_text(
            'name: Pre-filled syringes\n'
            'description: Ready-to-use syringes for the same medicine.\n'
        )
        (groups_dir / 'other-group.yaml').write_text(
            'name: Other group\n'
            'description: A group with no measure in this import.\n'
        )
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'grouped-measure'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        (test_measure_dir / 'definition.yaml').write_text(f"""
name: Grouped Test Measure
short_name: grouped-measure
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
measure_group: Pre-filled syringes
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
""")
        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'grouped-measure')

        group = MeasureGroup.objects.get(slug='pre-filled-syringes')
        assert group.description == 'Ready-to-use syringes for the same medicine.'
        unused = MeasureGroup.objects.get(slug='other-group')
        assert unused.description == 'A group with no measure in this import.'
        measure = Measure.objects.get(slug='grouped-measure')
        assert measure.measure_group_id == group.id

    @pytest.mark.django_db
    def test_command_rejects_unknown_measure_group(self, tmp_path, measure_tags):
        groups_dir = tmp_path / 'measure_groups'
        groups_dir.mkdir()
        (groups_dir / 'pre-filled-syringes.yaml').write_text(
            'name: Pre-filled syringes\n'
            'description: Ready-to-use syringes for the same medicine.\n'
        )
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'unknown-group-measure'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        (test_measure_dir / 'definition.yaml').write_text(f"""
name: Unknown Group Measure
short_name: unknown-group-measure
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
measure_group: Not a real group
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
""")
        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'unknown-group-measure')

        assert not Measure.objects.filter(slug='unknown-group-measure').exists()
        assert not MeasureGroup.objects.filter(name='Not a real group').exists()
        assert MeasureGroup.objects.filter(slug='pre-filled-syringes').exists()

    @pytest.mark.django_db
    def test_command_sets_and_clears_flagship_measure(self, tmp_path, measure_tags):
        groups_dir = tmp_path / 'measure_groups'
        groups_dir.mkdir()
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'lvp_lidocaine_plasters'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        (test_measure_dir / 'definition.yaml').write_text(f"""
name: Lidocaine plasters
short_name: Lidocaine plasters
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
measure_group: Low value prescribing
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
""")

        def import_group(flagship_line):
            (groups_dir / 'low-value-prescribing.yaml').write_text(
                'name: Low value prescribing\n'
                f'{flagship_line}'
                'description: Low value items.\n'
            )
            with patch('viewer.management.commands.import_measures.Path') as mock_path:
                mock_path.return_value.parent.parent.parent = tmp_path
                call_command('import_measures', 'lvp_lidocaine_plasters')

        import_group('flagship: lvp_lidocaine_plasters\n')
        group = MeasureGroup.objects.get(slug='low-value-prescribing')
        assert group.flagship_measure.slug == 'lvp_lidocaine_plasters'

        import_group('')
        group.refresh_from_db()
        assert group.flagship_measure is None

    @pytest.mark.django_db
    def test_command_rejects_flagship_from_another_group(self, tmp_path, measure_tags):
        groups_dir = tmp_path / 'measure_groups'
        groups_dir.mkdir()
        (groups_dir / 'low-value-prescribing.yaml').write_text(
            'name: Low value prescribing\n'
            'flagship: other-measure\n'
        )
        (groups_dir / 'other-group.yaml').write_text('name: Other group\n')
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'other-measure'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        (test_measure_dir / 'definition.yaml').write_text(f"""
name: Other measure
short_name: Other measure
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: dose
measure_group: Other group
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
""")
        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'other-measure')

        group = MeasureGroup.objects.get(slug='low-value-prescribing')
        assert group.flagship_measure is None

    def test_validate_measure_yaml_valid_annotations(self, valid_measure_data):
        valid_measure_data['annotations'] = [
            {'date': '2025-01-01', 'label': 'Vertical event', 'colour': '#DC3220'},
            {'value': 12.5, 'label': 'Target', 'colour': '#1F2937'},
        ]
        validate_measure_yaml(valid_measure_data)

    @pytest.mark.parametrize(
        'annotation, error',
        [
            ({'label': 'Neither', 'colour': '#DC3220'}, 'exactly one of date'),
            ({'date': '2025-01-01', 'value': 39, 'label': 'Both', 'colour': '#DC3220'}, 'exactly one of date'),
            ({'date': '', 'label': 'Empty date', 'colour': '#DC3220'}, 'YYYY-MM-DD'),
            ({'value': 'high', 'label': 'Bad value', 'colour': '#fb8f2b'}, 'value must be a number'),
            ({'value': True, 'label': 'Bool value', 'colour': '#fb8f2b'}, 'value must be a number'),
            ({'value': 39, 'label': 'Missing colour'}, '6-digit hex code'),
            ({'value': 39, 'label': 'Bad colour', 'colour': 'red'}, '6-digit hex code'),
        ],
    )
    def test_validate_measure_yaml_invalid_annotations(self, valid_measure_data, annotation, error):
        valid_measure_data['annotations'] = [annotation]
        with pytest.raises(SchemaError, match=error):
            validate_measure_yaml(valid_measure_data)

    @pytest.mark.django_db
    def test_command_imports_vertical_and_horizontal_annotations(self, tmp_path, measure_tags):
        measures_dir = tmp_path / 'measures'
        measures_dir.mkdir()
        test_measure_dir = measures_dir / 'annotated-measure'
        test_measure_dir.mkdir()
        (test_measure_dir / 'vmps.sql').write_text('')

        today = datetime.now().date()
        next_review = (today + timedelta(days=180)).strftime('%Y-%m-%d')
        (test_measure_dir / 'definition.yaml').write_text(f"""
name: Annotated Measure
short_name: Annotated
description: Test description
why_it_matters: Test why it matters
how_is_it_calculated: Test calculation method
tags: ['test-tag-1']
quantity_type: ddd
authored_by: Test Author
checked_by: Test Checker
date_reviewed: '{today}'
next_review: '{next_review}'
status: in_development
annotations:
  - date: 2024-11-27
    label: "Guidelines published"
    colour: "#DC3220"
  - value: 39
    label: "Access category target by 2029"
    description: "NHS England target"
    colour: "#fb8f2b"
""")

        with patch('viewer.management.commands.import_measures.Path') as mock_path:
            mock_path.return_value.parent.parent.parent = tmp_path
            call_command('import_measures', 'annotated-measure')

        measure = Measure.objects.get(slug='annotated-measure')
        annotations = list(MeasureAnnotation.objects.filter(measure=measure))
        assert len(annotations) == 2

        vertical = next(a for a in annotations if a.date is not None)
        assert vertical.date == date(2024, 11, 27)
        assert vertical.value is None
        assert vertical.label == 'Guidelines published'
        assert vertical.colour == '#DC3220'

        horizontal = next(a for a in annotations if a.value is not None)
        assert horizontal.date is None
        assert horizontal.value == 39.0
        assert horizontal.label == 'Access category target by 2029'
        assert horizontal.description == 'NHS England target'
        assert horizontal.colour == '#fb8f2b'
