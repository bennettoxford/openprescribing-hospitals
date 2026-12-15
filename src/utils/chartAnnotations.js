export function parseAnnotations(annotationsData) {
  if (!annotationsData || typeof annotationsData !== 'string') {
    return [];
  }
  try {
    const parsed = JSON.parse(annotationsData);
    return Array.isArray(parsed) ? parsed : [];
  } catch (error) {
    console.error('Failed to parse annotations:', error);
    return [];
  }
}

export function getXAxisRange(labels) {
  if (!Array.isArray(labels) || labels.length === 0) {
    return null;
  }

  let min = Infinity;
  let max = -Infinity;

  for (const label of labels) {
    const timestamp = new Date(label).getTime();
    if (Number.isFinite(timestamp)) {
      if (timestamp < min) min = timestamp;
      if (timestamp > max) max = timestamp;
    }
  }

  if (!Number.isFinite(min) || !Number.isFinite(max)) {
    return null;
  }

  return [min, max];
}

function formatAnnotationLabelHtml(annotation) {
  if (annotation.description) {
    return `<div style="padding: 6px 10px; min-width: 200px; max-width: 500px; word-wrap: break-word;">
              <div style="font-weight: 600; margin-bottom: 3px; line-height: 1.2;">${annotation.label}</div>
              <div style="color: #666; font-size: 11px; line-height: 1.3; word-wrap: break-word;">${annotation.description}</div>
            </div>`;
  }
  return `<div style="font-weight: 600;padding: 6px 10px; min-width: 200px;">${annotation.label}</div>`;
}

function buildLabelOptions(colour, cursor) {
  return {
    allowOverlap: true,
    backgroundColor: 'rgba(255, 255, 255, 0.9)',
    borderColor: colour,
    borderRadius: 4,
    borderWidth: 1,
    style: {
      color: '#333',
      fontSize: '12px',
      fontWeight: 'normal',
      width: 'auto',
      minWidth: '200px',
      maxWidth: '500px',
      whiteSpace: 'normal',
      textAlign: 'left',
      cursor,
    },
    useHTML: true,
    shape: 'rect',
  };
}

function point(x, y) {
  return { xAxis: 0, yAxis: 0, x, y };
}

// Each annotation is a fixed dashed line plus a separate label that can be
// dragged along that line.
function buildAnnotationPair(annotation, id, linePoints, labelPoint, draggable, cursor) {
  return [
    {
      id: `annotation-line-${id}`,
      draggable: false,
      zIndex: 6,
      shapes: [{
        type: 'path',
        points: linePoints,
        stroke: annotation.colour,
        strokeWidth: 2,
        dashStyle: 'Dash',
        fill: 'none',
      }],
    },
    {
      id: `annotation-label-${id}`,
      draggable,
      zIndex: 7,
      labelOptions: buildLabelOptions(annotation.colour, cursor),
      labels: [{
        point: labelPoint,
        text: formatAnnotationLabelHtml(annotation),
        useHTML: true,
      }],
    },
  ];
}

export function createChartAnnotations(annotationsData, yAxisRange = [0, 100], xAxisRange = null) {
  return parseAnnotations(annotationsData).flatMap((annotation, index) => {
    // Horizontal line: annotation has a y-axis value instead of a date
    if (annotation.value != null) {
      if (!xAxisRange) {
        return [];
      }
      const y = annotation.value;
      const midX = (xAxisRange[0] + xAxisRange[1]) / 2;
      return buildAnnotationPair(
        annotation,
        `${index}-value-${y}`,
        [point(xAxisRange[0], y), point(xAxisRange[1], y)],
        point(midX, y),
        'x',
        'ew-resize'
      );
    }

    if (!annotation.date) {
      return [];
    }
    const x = new Date(annotation.date).getTime();
    if (!Number.isFinite(x)) {
      return [];
    }
    return buildAnnotationPair(
      annotation,
      `${index}-${annotation.date}`,
      [point(x, yAxisRange[0]), point(x, yAxisRange[1])],
      point(x, yAxisRange[1] * 0.9),
      'y',
      'ns-resize'
    );
  });
}
