import { shouldIncludeDate } from './analyseData.js';

export function formatMonthLabel(dateStr) {
    if (!dateStr) return '';
    const [year, month] = String(dateStr).split('-').map(Number);
    if (!year || !month) return '';
    return new Date(Date.UTC(year, month - 1, 1)).toLocaleDateString('en-GB', {
        month: 'short',
        year: 'numeric',
        timeZone: 'UTC',
    });
}

export function formatCustomRangeLabel(start, end) {
    if (!start || !end) return '';
    const startYM = start.slice(0, 7);
    const endYM = end.slice(0, 7);
    if (startYM > endYM) return '';
    const startLabel = formatMonthLabel(start);
    return startYM === endYM ? startLabel : `${startLabel} - ${formatMonthLabel(end)}`;
}

export function getPresetCustomRange(period, months, latestDate) {
    if (!months?.length) return { start: '', end: '' };
    const matching =
        period === 'custom'
            ? months
            : months.filter((m) => shouldIncludeDate(m, period, latestDate));
    const pool = matching.length ? matching : months;
    return { start: pool[0], end: pool[pool.length - 1] };
}
