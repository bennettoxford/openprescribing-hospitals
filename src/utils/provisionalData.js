const HALF_MONTH_MS = 15 * 24 * 3600 * 1000;

function endOfMonthUtc(timestamp) {
  const d = new Date(timestamp);
  return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 0, 23, 59, 59, 999);
}

export function parseProvisionalDateRange(rawRange) {
  if (!rawRange) {
    return null;
  }

  let parsed = rawRange;
  if (typeof rawRange === 'string') {
    const trimmed = rawRange.trim();
    if (!trimmed || trimmed === 'null' || trimmed === 'undefined') {
      return null;
    }
    try {
      parsed = JSON.parse(trimmed);
    } catch (error) {
      console.error('Failed to parse provisional date range:', error);
      return null;
    }
  }

  if (!parsed || typeof parsed !== 'object' || !parsed.start || !parsed.end) {
    return null;
  }

  const startMs = new Date(parsed.start).getTime();
  const endMs = new Date(parsed.end).getTime();
  if (!Number.isFinite(startMs) || !Number.isFinite(endMs) || startMs > endMs) {
    return null;
  }

  return {
    startMs,
    endOfMonthMs: endOfMonthUtc(endMs),
  };
}

export function getProvisionalBandBounds(provisionalRange, xAxisRange) {
  if (!provisionalRange || !Array.isArray(xAxisRange) || xAxisRange.length < 2) {
    return null;
  }

  const [xMin, xMax] = xAxisRange;
  if (!Number.isFinite(xMin) || !Number.isFinite(xMax)) {
    return null;
  }

  if (provisionalRange.startMs > xMax || provisionalRange.endOfMonthMs < xMin) {
    return null;
  }

  // If only the final plotted point is provisional (startMs === xMax),
  // extend left by half a month so the shaded strip remains visible.
  let from = Math.max(provisionalRange.startMs, xMin);
  if (from >= xMax) {
    from = Math.max(xMin, provisionalRange.startMs - HALF_MONTH_MS);
  }

  return {
    from,
    to: provisionalRange.endOfMonthMs,
  };
}

export function createProvisionalPlotBand(bounds, { includeLabel = true } = {}) {
  if (!bounds) {
    return [];
  }

  const band = {
    id: 'provisional-data-band',
    from: bounds.from,
    to: bounds.to,
    color: 'rgba(245, 158, 11, 0.08)',
    zIndex: 0,
  };

  if (includeLabel) {
    band.label = {
      text: '<span class="provisional-info-icon" role="button" tabindex="0" aria-label="Provisional data information">i</span>',
      useHTML: true,
      align: 'right',
      verticalAlign: 'bottom',
      textAlign: 'right',
      x: -8,
      y: -8,
    };
  }

  return [band];
}

export function createProvisionalPlotLine(bounds, xAxisRange) {
  if (!bounds || !Array.isArray(xAxisRange) || bounds.from <= xAxisRange[0]) {
    return [];
  }

  return [{
    id: 'provisional-data-boundary',
    value: bounds.from,
    color: 'rgba(217, 119, 6, 0.35)',
    width: 1,
    dashStyle: 'Dash',
    zIndex: 3,
  }];
}

export function isTimestampProvisional(timestamp, provisionalRange) {
  if (!provisionalRange || !Number.isFinite(timestamp)) {
    return false;
  }
  return timestamp >= provisionalRange.startMs && timestamp <= provisionalRange.endOfMonthMs;
}

export function filterProvisionalData(data, provisionalRange) {
  if (!data || !Array.isArray(data.labels) || !provisionalRange) {
    return data;
  }

  const keptIndices = [];
  for (let i = 0; i < data.labels.length; i++) {
    const timestamp = new Date(data.labels[i]).getTime();
    if (!isTimestampProvisional(timestamp, provisionalRange)) {
      keptIndices.push(i);
    }
  }

  if (keptIndices.length === data.labels.length) {
    return data;
  }

  const pickByIndex = (arr) => (Array.isArray(arr) ? keptIndices.map((i) => arr[i]) : arr);

  return {
    ...data,
    labels: pickByIndex(data.labels),
    datasets: Array.isArray(data.datasets)
      ? data.datasets.map((dataset) => ({
          ...dataset,
          data: pickByIndex(dataset.data),
          numerator: pickByIndex(dataset.numerator),
          denominator: pickByIndex(dataset.denominator),
        }))
      : data.datasets,
  };
}
