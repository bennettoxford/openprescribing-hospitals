import { describe, it, expect, vi } from 'vitest';
import {
  EXPORT_MIN_HEIGHT,
  EXPORT_BASE_HEIGHT,
  resizeChartForExportLegend
} from '../../utils/chartExport.js';

function makeChart({ display = true, legendHeight }) {
  return {
    chartHeight: EXPORT_MIN_HEIGHT,
    legend: { display, legendHeight },
    setSize: vi.fn()
  };
}

describe('resizeChartForExportLegend', () => {
  it('expands chart height to fit a tall legend', () => {
    const chart = makeChart({ legendHeight: 200 });

    resizeChartForExportLegend(chart);

    expect(chart.setSize).toHaveBeenCalledWith(undefined, EXPORT_BASE_HEIGHT + 200, false);
  });

  it('keeps the minimum height when the legend is small', () => {
    const chart = makeChart({ legendHeight: 40 });

    resizeChartForExportLegend(chart);

    expect(chart.setSize).not.toHaveBeenCalled();
  });

  it('does nothing when the legend is hidden', () => {
    const chart = makeChart({ display: false, legendHeight: 200 });

    resizeChartForExportLegend(chart);

    expect(chart.setSize).not.toHaveBeenCalled();
  });
});
