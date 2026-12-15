import { describe, it, expect } from 'vitest';
import { getXAxisRange, createChartAnnotations } from '../../utils/chartAnnotations.js';

describe('chartAnnotations', () => {
  describe('getXAxisRange', () => {
    it('returns min and max timestamps from date labels', () => {
      expect(getXAxisRange(['2024-03-01', '2024-01-01', '2024-06-01'])).toEqual([
        new Date('2024-01-01').getTime(),
        new Date('2024-06-01').getTime(),
      ]);
    });
  });

  describe('createChartAnnotations', () => {
    const xRange = [new Date('2024-01-01').getTime(), new Date('2025-01-01').getTime()];

    it('returns no annotations for empty or invalid input', () => {
      expect(createChartAnnotations('', [0, 100], xRange)).toEqual([]);
      expect(createChartAnnotations('not-json', [0, 100], xRange)).toEqual([]);
      expect(createChartAnnotations('null', [0, 100], xRange)).toEqual([]);
      expect(createChartAnnotations('{}', [0, 100], xRange)).toEqual([]);
    });

    it('creates a vertical line with a vertically draggable label when date is set', () => {
      const [line, label] = createChartAnnotations(
        JSON.stringify([{ date: '2024-06-01', value: null, label: 'Guideline published', colour: '#DC3220' }]),
        [0, 100],
        xRange
      );

      const x = new Date('2024-06-01').getTime();
      expect(line.shapes[0].points.map((p) => [p.x, p.y])).toEqual([[x, 0], [x, 100]]);
      expect(line.shapes[0].stroke).toBe('#DC3220');
      expect(label.draggable).toBe('y');
      expect(label.labels[0].point.x).toBe(x);
    });

    it('creates a horizontal line with a horizontally draggable label when value is set', () => {
      const [line, label] = createChartAnnotations(
        JSON.stringify([{
          date: null,
          value: 39,
          label: 'Access category target by 2029',
          description: 'NHS England target',
          colour: '#fb8f2b',
        }]),
        [0, 100],
        xRange
      );

      expect(line.shapes[0].points.map((p) => [p.x, p.y])).toEqual([[xRange[0], 39], [xRange[1], 39]]);
      expect(line.shapes[0].stroke).toBe('#fb8f2b');
      expect(label.draggable).toBe('x');
      expect(label.labels[0].point).toMatchObject({ x: (xRange[0] + xRange[1]) / 2, y: 39 });
      expect(label.labels[0].text).toContain('Access category target by 2029');
      expect(label.labels[0].text).toContain('NHS England target');
    });

    it('handles a horizontal annotation at value 0 and skips horizontal annotations without xAxisRange', () => {
      const [line] = createChartAnnotations(
        JSON.stringify([{ date: null, value: 0, label: 'Baseline', colour: '#fb8f2b' }]),
        [0, 100],
        xRange
      );
      expect(line.shapes[0].points.map((p) => [p.x, p.y])).toEqual([[xRange[0], 0], [xRange[1], 0]]);

      expect(
        createChartAnnotations(
          JSON.stringify([{ date: null, value: 39, label: 'Target', colour: '#fb8f2b' }]),
          [0, 100],
          null
        )
      ).toEqual([]);
    });
  });
});
