export const EXPORT_CHART_WIDTH = 1120;
export const EXPORT_MIN_HEIGHT = 630;
// Height reserved for everything except the legend (plot area, axes, spacing, credits).
export const EXPORT_BASE_HEIGHT = 580;

/**
 * Legend overrides applied only when exporting a chart image.
 * Moves the legend to a multi-column horizontal grid at the bottom
 * and disables pagination so all legend items appear in the download.
 */
export const EXPORT_LEGEND_OPTIONS = {
  align: 'left',
  verticalAlign: 'bottom',
  layout: 'horizontal',
  navigation: {
    enabled: false
  },
  useHTML: false,
  y: 0,
  margin: 16,
  itemWidth: 265,
  itemMarginTop: 2,
  itemMarginBottom: 2,
  itemStyle: {
    fontSize: '12px',
    fontWeight: 'normal',
    color: '#1f2937',
    textOverflow: 'ellipsis',
    width: '230px'
  }
};

/**
 * Expands the off-screen export chart copy height so the full bottom legend
 * fits without shrinking the plot area.
 */
export function resizeChartForExportLegend(chart) {
  if (!chart.legend.display) return;
  const height = EXPORT_BASE_HEIGHT + chart.legend.legendHeight;
  if (height > chart.chartHeight) chart.setSize(undefined, height, false);
}
