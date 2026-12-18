import { describe, it, expect } from 'vitest';
import {
    formatMonthLabel,
    formatCustomRangeLabel,
    getPresetCustomRange,
} from '../../components/analyse/lib/totalsPeriod.js';

describe('totalsPeriod helpers', () => {
    const sampleMonths = [
        '2023-09-01',
        '2023-10-01',
        '2023-11-01',
        '2023-12-01',
        '2024-01-01',
        '2024-02-01',
        '2024-03-01',
        '2024-04-01',
        '2024-05-01',
        '2024-06-01',
        '2024-07-01',
        '2024-08-01',
        '2024-09-01',
        '2024-10-01',
        '2024-11-01',
    ];
    const latestDate = new Date('2024-11-01T00:00:00Z');

    describe('formatMonthLabel and formatCustomRangeLabel', () => {
        it('formats month strings in UTC en-GB', () => {
            expect(formatMonthLabel('2024-01-01')).toBe('Jan 2024');
            expect(formatMonthLabel('2024-09-01')).toBe('Sept 2024');
            expect(formatMonthLabel('')).toBe('');
        });

        it('formats single-month without separator and multi-month with dash', () => {
            expect(formatCustomRangeLabel('2024-10-01', '2024-10-01')).toBe('Oct 2024');
            expect(formatCustomRangeLabel('2024-10-01', '2024-11-01')).toBe('Oct 2024 - Nov 2024');
            expect(formatCustomRangeLabel('2024-11-01', '2024-10-01')).toBe('');
        });
    });

    describe('getPresetCustomRange', () => {
        it('seeds custom range from each preset using shouldIncludeDate', () => {
            expect(getPresetCustomRange('all', sampleMonths, latestDate)).toEqual({
                start: '2023-09-01',
                end: '2024-11-01',
            });
            expect(getPresetCustomRange('latest_month', sampleMonths, latestDate)).toEqual({
                start: '2024-11-01',
                end: '2024-11-01',
            });
            expect(getPresetCustomRange('latest_year', sampleMonths, latestDate)).toEqual({
                start: '2024-01-01',
                end: '2024-11-01',
            });
            expect(getPresetCustomRange('current_fy', sampleMonths, latestDate)).toEqual({
                start: '2024-04-01',
                end: '2024-11-01',
            });
            expect(getPresetCustomRange('last_12_months', sampleMonths, latestDate)).toEqual({
                start: '2023-12-01',
                end: '2024-11-01',
            });
        });

        it('uses previous April for current_fy when latest month is Jan-Mar', () => {
            const winterMonths = ['2023-04-01', '2023-09-01', '2024-01-01', '2024-02-01'];
            expect(
                getPresetCustomRange('current_fy', winterMonths, new Date('2024-02-01T00:00:00Z'))
            ).toEqual({
                start: '2023-04-01',
                end: '2024-02-01',
            });
        });

        it('returns empty bounds when months list is empty', () => {
            expect(getPresetCustomRange('all', [], null)).toEqual({ start: '', end: '' });
        });
    });
});
