import { describe, it, expect } from 'vitest';
import {
    shouldIncludeDate,
    processAnalysisData,
    processTableDataByMode,
} from '../../components/analyse/lib/analyseData.js';

describe('totals table custom date range filtering', () => {
    describe('shouldIncludeDate with custom period', () => {
        const latest = new Date('2025-03-01T00:00:00Z');

        it('includes months inclusively within a cross-year range', () => {
            const customRange = { start: '2024-09-01', end: '2025-02-01' };

            expect(shouldIncludeDate('2024-08-01', 'custom', latest, customRange)).toBe(false);
            expect(shouldIncludeDate('2024-09-01', 'custom', latest, customRange)).toBe(true);
            expect(shouldIncludeDate('2024-12-01', 'custom', latest, customRange)).toBe(true);
            expect(shouldIncludeDate('2025-01-01', 'custom', latest, customRange)).toBe(true);
            expect(shouldIncludeDate('2025-02-01', 'custom', latest, customRange)).toBe(true);
            expect(shouldIncludeDate('2025-03-01', 'custom', latest, customRange)).toBe(false);
        });

        it('matches a single month when start and end are identical', () => {
            const customRange = { start: '2024-11-01', end: '2024-11-01' };

            expect(shouldIncludeDate('2024-10-01', 'custom', latest, customRange)).toBe(false);
            expect(shouldIncludeDate('2024-11-01', 'custom', latest, customRange)).toBe(true);
            expect(shouldIncludeDate('2024-12-01', 'custom', latest, customRange)).toBe(false);
        });

        it('returns false for missing, incomplete, or inverted ranges', () => {
            expect(shouldIncludeDate('2024-11-01', 'custom', latest, null)).toBe(false);
            expect(shouldIncludeDate('2024-11-01', 'custom', latest, {})).toBe(false);
            expect(
                shouldIncludeDate('2024-11-01', 'custom', latest, {
                    start: '2025-02-01',
                    end: '2024-09-01',
                })
            ).toBe(false);
        });
    });

    describe('processTableDataByMode with custom period', () => {
        const months = [
            '2024-08-01',
            '2024-09-01',
            '2024-10-01',
            '2024-11-01',
            '2024-12-01',
            '2025-01-01',
        ];
        const latestDate = new Date('2025-01-01T00:00:00Z');
        const customRange = { start: '2024-09-01', end: '2024-12-01' };

        const items = [
            {
                vmp__code: '100',
                vmp__name: 'Drug A 10mg tablets',
                vmp__vtm__name: 'Drug A',
                ingredient_names: ['Ingredient A'],
                unit: 'tablet',
                organisation__ods_code: 'TA',
                organisation__ods_name: 'Trust Alpha',
                organisation__region: 'North',
                organisation__icb: 'ICB North 1',
                data: [100, 10, 20, 30, 40, 200],
            },
            {
                vmp__code: '200',
                vmp__name: 'Drug B 5ml ampoules',
                vmp__vtm__name: 'Drug B',
                ingredient_names: ['Ingredient B'],
                unit: 'ampoule',
                organisation__ods_code: 'TB',
                organisation__ods_name: 'Trust Beta',
                organisation__region: 'South',
                organisation__icb: 'ICB South 1',
                data: [500, 5, 5, 5, 5, 600],
            },
        ];

        const { aggregatedData } = processAnalysisData(months, items);
        const allOrgs = ['Trust Alpha', 'Trust Beta', 'Trust Gamma'];
        const regionsHierarchy = [
            { region: 'North', icbs: [{ name: 'ICB North 1' }] },
            { region: 'South', icbs: [{ name: 'ICB South 1' }] },
        ];

        const runMode = (mode, selectedOrgs = []) =>
            processTableDataByMode(
                items,
                mode,
                'custom',
                aggregatedData,
                latestDate,
                selectedOrgs,
                allOrgs,
                months,
                regionsHierarchy,
                'all',
                customRange
            );

        it('aggregates only custom-range months in trust mode', () => {
            const rows = runMode('trust', ['Trust Alpha']);

            expect(rows.find((r) => r.key === 'Selected trust (1)').total).toBe(100);
            expect(rows.find((r) => r.key === 'Trust Alpha').total).toBe(100);
            expect(rows.find((r) => r.key === 'All other trusts (2)').total).toBe(20);
            expect(rows.find((r) => r.key === 'Trust Beta').total).toBe(20);
            expect(rows.find((r) => r.key === 'Trust Gamma').total).toBe(0);
        });

        it('aggregates only custom-range months in aggregated modes (region, icb, national)', () => {
            expect(runMode('region').find((r) => r.key === 'North').total).toBe(100);
            expect(runMode('region').find((r) => r.key === 'South').total).toBe(20);
            expect(runMode('icb').find((r) => r.key === 'ICB North 1').total).toBe(100);
            expect(runMode('national').find((r) => r.key === 'National').total).toBe(120);
        });

        it('aggregates only custom-range months in raw modes (product, productGroup, ingredient, unit)', () => {
            expect(runMode('product').find((r) => r.key === 'Drug A 10mg tablets').total).toBe(100);
            expect(runMode('productGroup').find((r) => r.key === 'Drug A').total).toBe(100);
            expect(runMode('ingredient').find((r) => r.key === 'Ingredient B').total).toBe(20);
            expect(runMode('unit').find((r) => r.key === 'tablet').total).toBe(100);
        });
    });
});
