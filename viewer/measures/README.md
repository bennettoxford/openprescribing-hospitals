# Measures creation

This directory contains measure definitions and the SQL queries that define the products included in each measure.

Each measure should have its own directory containing:
- `definition.yaml` - The measure's metadata and configuration
- `vmps.sql` - The SQL query that defines the measure's logic

## YAML Definition Format

Each measure requires a `definition.yaml` file with the following structure:

```yaml
name: full name # Full name of the measure/indicator
short_name: short name # Abbreviated name or acronym
description: Description # Brief 1-2 sentence description of what this measure identifies
short_description: Brief summary # Optional; used in list view when present, otherwise description is used
why_it_matters: |
    Why it matters
how_is_it_calculated: >
    How it is calculated
tags:
    # List relevant categories (e.g. Safety, Prescribing, Monitoring)
    - Safety
quantity_type: dose # Type of measurement (e.g. scmd, dose, ingredient, ddd, indicative_cost)
denominator: 1000_admissions # Optional; external denominator (1000_admissions)
y_axis_label: Custom label # Optional; overrides the default chart y-axis label when set
lower_is_better: true # true, false, or null when no value judgement
authored_by: John Doe # Name of original author
checked_by: Jane Smith # Name of clinical/technical reviewer
date_reviewed: 2024-03-20 # Date of last review (YYYY-MM-DD)
next_review: 2025-03-20 # Date of next scheduled review (YYYY-MM-DD)
first_published: 2024-03-20 # Date of first publication (YYYY-MM-DD)
status: in_development # in_development, preview, published, archived
archive_date: 2025-03-10 # Required when status is archived (YYYY-MM-DD)
archive_description: | # Required when status is archived
    Reason for archiving 
default_view_mode: trust # Default view mode (trust, icb, region, national)
changelog: | # Optional. Each line is "- YYYY-MM-DD: description"
    - 2025-05-07: First published
    - 2026-10-20: Added product
annotations:  # Optional. Set either date (vertical line) or value (horizontal line), not both
    - date: 2025-08-01
      label: "Annotation label"
      description: "Annotation description"
      colour: "#DC3220"  # Required 6-digit hex code
    - value: 39  # Y-axis threshold/target value
      label: "Target label"
      description: "Optional target description"
      colour: "#fb8f2b"  # Required 6-digit hex code
```

Set `lower_is_better: null` for measures where we do not apply a better/worse interpretation.

## Importing Measures

To import measures, run the `import_measures` management command with the following syntax:

```bash
python manage.py import_measures [folder_name]
```

If no folder name is provided, all measures in the `measures` directory will be imported. The name of the folder determines the slug of the measure.

## Fetching measure products

To fetch the products included in a measure, run the `get_measure_vmps` management command with the following syntax:

```bash
python manage.py get_measure_vmps [measure_slug]
```

## Calculating measure values

To calculate the value of a measure, run the `compute_measures` management command with the following syntax:

```bash
python manage.py compute_measures [measure_slug]
```



