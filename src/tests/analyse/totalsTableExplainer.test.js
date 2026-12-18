import { describe, it, expect } from 'vitest';
import { getTableExplainerText } from '../../components/analyse/lib/analysisScope.js';

describe('getTableExplainerText custom period copy', () => {
    it('describes a multi-month custom date range', () => {
        const text = getTableExplainerText('product', {
            selectedPeriod: 'custom',
            customDateRange: 'Sept 2024 - Feb 2025',
        });

        expect(text).toContain('across the period Sept 2024 - Feb 2025');
    });

    it('describes a single-month custom selection concisely', () => {
        const text = getTableExplainerText('trust', {
            selectedPeriod: 'custom',
            customDateRange: 'Sept 2024',
        });

        expect(text).toContain('issued by NHS trust for Sept 2024');
    });

    it('falls back gracefully when no customDateRange string is supplied', () => {
        const text = getTableExplainerText('national', {
            selectedPeriod: 'custom',
            customDateRange: '',
        });

        expect(text).toContain('for the selected custom period');
    });
});
