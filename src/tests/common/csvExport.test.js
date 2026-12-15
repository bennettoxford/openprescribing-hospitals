import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import JSZip from 'jszip';
import {
    convertMeasureDataToCSV,
    convertPercentilesToCSV,
    exportMeasureDataToCSV,
} from '../../utils/csvExport.js';

const SAMPLE_ORG_DATA = {
    organisations: [
        {
            name: 'Trust B',
            ods_code: 'R2',
            available: true,
            data: [
                { month: '2024-02-01', numerator: 10, denominator: 50, quantity: 20 },
                { month: '2024-01-01', numerator: 0, denominator: 40, quantity: 0 },
            ],
        },
        {
            name: 'Trust "A", NHS',
            ods_code: 'R1',
            available: true,
            data: [
                { month: '2024-01-01', numerator: 25, denominator: 100, quantity: 25 },
            ],
        },
        {
            name: 'Trust Empty',
            ods_code: 'R3',
            available: false,
            data: [],
        },
    ],
    org_codes: {
        'Trust "A", NHS': 'R1',
        'Trust B': 'R2',
        'Trust Empty': 'R3',
    },
    org_regions: {
        'Trust "A", NHS': 'North West',
        'Trust B': 'London',
    },
    org_icbs: {
        'Trust "A", NHS': 'ICB One',
        'Trust B': 'ICB Two',
    },
    trust_types: {
        'Trust "A", NHS': 'Acute - Teaching',
        'Trust B': 'Community',
    },
};

const SAMPLE_REGION_DATA = [
    {
        name: 'South East',
        code: 'Y59',
        data: [
            { month: '2024-02-01', numerator: 40, denominator: 200, quantity: 20 },
            { month: '2024-01-01', numerator: 30, denominator: 150, quantity: 20 },
        ],
    },
    {
        name: 'London',
        code: 'Y56',
        data: [
            { month: '2024-01-01', numerator: 15, denominator: 100, quantity: 15 },
        ],
    },
];

const SAMPLE_NATIONAL_DATA = {
    name: 'National',
    data: [
        { month: '2024-02-01', numerator: 100, denominator: 400, quantity: 25 },
        { month: '2024-01-01', numerator: 80, denominator: 400, quantity: 20 },
    ],
};

const SAMPLE_PERCENTILES = [
    { month: '2024-01-01', percentile: 5, quantity: 0 },
    { month: '2024-01-01', percentile: 25, quantity: null },
    { month: '2024-01-01', percentile: 50, quantity: 22.5 },
    { month: '2024-01-01', percentile: 95, quantity: 60 },
];

describe('convertPercentilesToCSV', () => {
    it('leaves null and missing percentiles blank', () => {
        const csv = convertPercentilesToCSV(SAMPLE_PERCENTILES);
        const lines = csv.split('\n');

        expect(lines).toHaveLength(2);
        expect(lines[0]).toBe(
            'Date,5th Percentile,15th Percentile,25th Percentile,35th Percentile,45th Percentile,50th Percentile,55th Percentile,65th Percentile,75th Percentile,85th Percentile,95th Percentile'
        );
        expect(lines[1]).toBe('2024-01-01,0,,,,,22.5,,,,,60');
    });
});

describe('convertMeasureDataToCSV', () => {
    it('exports all trusts with numerator, denominator, and value sorted by trust and month', () => {
        const csv = convertMeasureDataToCSV({
            mode: 'trust',
            orgData: SAMPLE_ORG_DATA,
            selectedItems: [],
            hasDenominators: true,
        });

        expect(csv.split('\n')).toEqual([
            'Date,Trust Code,Trust Name,Region,ICB,Trust Type,Numerator,Denominator,Value',
            '2024-01-01,R1,"Trust ""A"", NHS","North West","ICB One","Acute - Teaching",25,100,25',
            '2024-01-01,R2,"Trust B","London","ICB Two","Community",0,40,0',
            '2024-02-01,R2,"Trust B","London","ICB Two","Community",10,50,20',
        ]);
    });

    it('omits numerator and denominator columns for measures without denominators', () => {
        const csv = convertMeasureDataToCSV({
            mode: 'trust',
            orgData: SAMPLE_ORG_DATA,
            selectedItems: ['Trust B'],
            hasDenominators: false,
        });

        expect(csv.split('\n')).toEqual([
            'Date,Trust Code,Trust Name,Region,ICB,Trust Type,Value',
            '2024-01-01,R2,"Trust B","London","ICB Two","Community",0',
            '2024-02-01,R2,"Trust B","London","ICB Two","Community",20',
        ]);
    });

    it('exports region mode data with numerator, denominator, and value', () => {
        const csv = convertMeasureDataToCSV({
            mode: 'region',
            regionData: SAMPLE_REGION_DATA,
            selectedItems: ['South East'],
            hasDenominators: true,
        });

        expect(csv.split('\n')).toEqual([
            'Date,Region Code,Region Name,Numerator,Denominator,Value',
            '2024-01-01,Y59,"South East",30,150,20',
            '2024-02-01,Y59,"South East",40,200,20',
        ]);
    });

    it('exports national mode data sorted by month', () => {
        const csv = convertMeasureDataToCSV({
            mode: 'national',
            nationalData: SAMPLE_NATIONAL_DATA,
            hasDenominators: true,
        });

        expect(csv.split('\n')).toEqual([
            'Date,Numerator,Denominator,Value',
            '2024-01-01,80,400,20',
            '2024-02-01,100,400,25',
        ]);
    });

    it('returns empty string when no data is available', () => {
        expect(convertMeasureDataToCSV({ mode: 'trust', orgData: { organisations: [] } })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'trust', orgData: {} })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'trust', orgData: null })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'national', nationalData: { data: [] } })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'national', nationalData: [] })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'region', regionData: null })).toBe('');
        expect(convertMeasureDataToCSV({ mode: 'icb', icbData: null })).toBe('');
    });
});

describe('exportMeasureDataToCSV', () => {
    let addedFiles;
    let fileSpy;
    let generateSpy;

    beforeEach(() => {
        addedFiles = {};
        fileSpy = vi.spyOn(JSZip.prototype, 'file').mockImplementation(function (name, content) {
            addedFiles[name] = content;
            return this;
        });
        generateSpy = vi.spyOn(JSZip.prototype, 'generateAsync').mockResolvedValue(new Blob());

        vi.stubGlobal('URL', {
            createObjectURL: vi.fn(() => 'blob:mock'),
            revokeObjectURL: vi.fn(),
        });
        vi.stubGlobal('document', {
            createElement: vi.fn(() => ({
                download: '',
                style: {},
                setAttribute: vi.fn(),
                click: vi.fn(),
            })),
            body: {
                appendChild: vi.fn(),
                removeChild: vi.fn(),
            },
        });
        vi.useFakeTimers({ toFake: ['Date'] });
        vi.setSystemTime(new Date('2026-01-01T12:00:00Z'));
    });

    afterEach(() => {
        fileSpy.mockRestore();
        generateSpy.mockRestore();
        vi.unstubAllGlobals();
        vi.useRealTimers();
    });

    it('puts trust measure data and percentiles into separate CSV files in the ZIP', async () => {
        exportMeasureDataToCSV({
            mode: 'trust',
            orgData: SAMPLE_ORG_DATA,
            percentilesData: SAMPLE_PERCENTILES,
            hasDenominators: true,
        });

        expect(Object.keys(addedFiles)).toEqual([
            'measure_2026-01-01_data.csv',
            'measure_2026-01-01_percentiles.csv',
        ]);
        expect(addedFiles['measure_2026-01-01_data.csv']).toContain('Numerator,Denominator,Value');
        expect(addedFiles['measure_2026-01-01_data.csv']).not.toContain('Percentile');
        expect(addedFiles['measure_2026-01-01_percentiles.csv']).toContain('50th Percentile');
    });
});
