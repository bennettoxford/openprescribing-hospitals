import { describe, it, expect } from 'vitest';
import {
  parseProvisionalDateRange,
  getProvisionalBandBounds,
  createProvisionalPlotBand,
  createProvisionalPlotLine,
  isTimestampProvisional,
  filterProvisionalData,
} from '../../utils/provisionalData.js';

describe('provisionalData', () => {
  describe('parseProvisionalDateRange', () => {
    it('returns null for empty, null, or invalid input', () => {
      expect(parseProvisionalDateRange(null)).toBeNull();
      expect(parseProvisionalDateRange('')).toBeNull();
      expect(parseProvisionalDateRange('null')).toBeNull();
      expect(parseProvisionalDateRange('not-json')).toBeNull();
      expect(parseProvisionalDateRange('{}')).toBeNull();
      expect(
        parseProvisionalDateRange(JSON.stringify({ start: '2026-07-01', end: '2026-04-01' }))
      ).toBeNull();
    });

    it('parses a valid JSON string or object', () => {
      const json = JSON.stringify({ start: '2026-04-01', end: '2026-07-01' });
      const parsedFromString = parseProvisionalDateRange(json);
      const parsedFromObject = parseProvisionalDateRange({ start: '2026-04-01', end: '2026-07-01' });

      expect(parsedFromString).toEqual(parsedFromObject);
      expect(parsedFromString).toEqual({
        startMs: Date.UTC(2026, 3, 1),
        endOfMonthMs: Date.UTC(2026, 6, 31, 23, 59, 59, 999),
      });
    });
  });

  describe('getProvisionalBandBounds', () => {
    const range = parseProvisionalDateRange({ start: '2026-04-01', end: '2026-07-01' });

    it('returns null when provisional period does not overlap xAxisRange', () => {
      const archivedXRange = [Date.UTC(2024, 0, 1), Date.UTC(2026, 2, 1)];
      expect(getProvisionalBandBounds(range, archivedXRange)).toBeNull();
      expect(getProvisionalBandBounds(null, archivedXRange)).toBeNull();
      expect(getProvisionalBandBounds(range, null)).toBeNull();
    });

    it('returns bounds spanning from provisional start to end of final provisional month', () => {
      const xRange = [Date.UTC(2024, 7, 1), Date.UTC(2026, 6, 1)];
      expect(getProvisionalBandBounds(range, xRange)).toEqual({
        from: Date.UTC(2026, 3, 1),
        to: Date.UTC(2026, 6, 31, 23, 59, 59, 999),
      });
    });

    it('extends left by half a month when only the final plotted point is provisional', () => {
      const singleMonthRange = parseProvisionalDateRange({ start: '2026-07-01', end: '2026-07-01' });
      const xRange = [Date.UTC(2026, 0, 1), Date.UTC(2026, 6, 1)];
      const bounds = getProvisionalBandBounds(singleMonthRange, xRange);

      expect(bounds.from).toBe(Date.UTC(2026, 6, 1) - 15 * 24 * 3600 * 1000);
      expect(bounds.to).toBe(Date.UTC(2026, 6, 31, 23, 59, 59, 999));
    });
  });

  describe('createProvisionalPlotBand and createProvisionalPlotLine', () => {
    const range = parseProvisionalDateRange({ start: '2026-04-01', end: '2026-07-01' });
    const xRange = [Date.UTC(2024, 7, 1), Date.UTC(2026, 6, 1)];
    const bounds = getProvisionalBandBounds(range, xRange);

    it('creates a subtle plotBand and dashed boundary plotLine', () => {
      const bands = createProvisionalPlotBand(bounds);
      const lines = createProvisionalPlotLine(bounds, xRange);

      expect(bands).toHaveLength(1);
      expect(bands[0]).toMatchObject({
        id: 'provisional-data-band',
        from: Date.UTC(2026, 3, 1),
        to: Date.UTC(2026, 6, 31, 23, 59, 59, 999),
        color: 'rgba(245, 158, 11, 0.08)',
        zIndex: 0,
      });
      expect(bands[0].label).toBeDefined();
      expect(createProvisionalPlotBand(bounds, { includeLabel: false })[0].label).toBeUndefined();

      expect(lines).toHaveLength(1);
      expect(lines[0]).toMatchObject({
        id: 'provisional-data-boundary',
        value: Date.UTC(2026, 3, 1),
        dashStyle: 'Dash',
        zIndex: 3,
      });
    });

    it('omits boundary plotLine when provisional data covers the entire chart', () => {
      const allProvisionalXRange = [Date.UTC(2026, 3, 1), Date.UTC(2026, 6, 1)];
      const fullBounds = getProvisionalBandBounds(range, allProvisionalXRange);
      expect(createProvisionalPlotBand(fullBounds)).toHaveLength(1);
      expect(createProvisionalPlotLine(fullBounds, allProvisionalXRange)).toEqual([]);
    });

    it('returns empty arrays when bounds are null', () => {
      expect(createProvisionalPlotBand(null)).toEqual([]);
      expect(createProvisionalPlotLine(null, xRange)).toEqual([]);
    });
  });

  describe('isTimestampProvisional', () => {
    const range = parseProvisionalDateRange({ start: '2026-04-01', end: '2026-07-01' });

    it('identifies timestamps inside and outside the provisional window', () => {
      expect(isTimestampProvisional(Date.UTC(2026, 2, 1), range)).toBe(false);
      expect(isTimestampProvisional(Date.UTC(2026, 3, 1), range)).toBe(true);
      expect(isTimestampProvisional(Date.UTC(2026, 6, 1), range)).toBe(true);
      expect(isTimestampProvisional(Date.UTC(2026, 7, 1), range)).toBe(false);
      expect(isTimestampProvisional(Date.UTC(2026, 3, 1), null)).toBe(false);
    });
  });

  describe('filterProvisionalData', () => {
    const range = parseProvisionalDateRange({ start: '2026-04-01', end: '2026-06-01' });

    it('removes provisional months from labels and aligned dataset arrays', () => {
      const chartData = {
        labels: ['2026-02-01', '2026-03-01', '2026-04-01', '2026-05-01'],
        datasets: [
          {
            label: 'Trust A',
            data: [10, 20, 30, 40],
            numerator: [1, 2, 3, 4],
            denominator: [10, 10, 10, 10],
          },
          {
            label: 'Percentiles',
            isRange: true,
            data: [
              { lower: 5, upper: 15 },
              { lower: 15, upper: 25 },
              { lower: 25, upper: 35 },
              { lower: 35, upper: 45 },
            ],
          },
        ],
      };

      const filtered = filterProvisionalData(chartData, range);

      expect(filtered.labels).toEqual(['2026-02-01', '2026-03-01']);
      expect(filtered.datasets[0]).toMatchObject({
        label: 'Trust A',
        data: [10, 20],
        numerator: [1, 2],
        denominator: [10, 10],
      });
      expect(filtered.datasets[1].data).toEqual([
        { lower: 5, upper: 15 },
        { lower: 15, upper: 25 },
      ]);
    });

    it('returns original data reference when no months are provisional or range is null', () => {
      const chartData = {
        labels: ['2026-02-01', '2026-03-01'],
        datasets: [{ label: 'Trust A', data: [10, 20] }],
      };

      expect(filterProvisionalData(chartData, range)).toBe(chartData);
      expect(filterProvisionalData(chartData, null)).toBe(chartData);
    });
  });
});
