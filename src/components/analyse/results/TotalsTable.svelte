<svelte:options customElement={{
    tag: 'totals-table',
    shadow: 'none'
  }} />

<script>
    import { tick } from 'svelte';
    import { analyseOptions } from '../../../stores/analyseOptionsStore';
    import { modeSelectorStore } from '../../../stores/modeSelectorStore';
    import { resultsStore } from '../../../stores/resultsStore';
    import { organisationSearchStore } from '../../../stores/organisationSearchStore';
    import { formatNumber } from '../../../utils/utils';
    import { convertTotalsTableToCSV, downloadCSV } from '../../../utils/csvExport.js';
    import { processTableDataByMode } from '../lib/analyseData.js';
    import {
        ANALYSIS_SCOPE,
        getModeDisplayName,
        getTableExplainerText,
        formatScopeFilterDescription,
    } from '../lib/analysisScope.js';
    import {
        formatCustomRangeLabel,
        formatMonthLabel,
        getPresetCustomRange,
    } from '../lib/totalsPeriod.js';
    export let data = [];
    export let quantityType = 'SCMD Quantity';
    export let searchType = 'vmp';

    let selectedPeriod = 'all';
    let customStartMonth = '';
    let customEndMonth = '';
    let hasUserSetCustomRange = false;
    let openDropdown = null;
    let customRangeEl;
    let latestMonth = '';
    let latestYear = '';
    let currentFY = '';
    let last12MonthsRange = '';
    let latestDateFromData = null;
    let dateRange = '';
    $: selectedMode = $modeSelectorStore.selectedMode || searchType;
    $: sortedMonths = ($resultsStore.analysisMonths || []).filter(Boolean).slice().sort();
    $: monthOptions = sortedMonths.map((value) => ({ value, label: formatMonthLabel(value) }));
    $: endMonthOptions = customStartMonth
        ? monthOptions.filter((o) => o.value >= customStartMonth)
        : monthOptions;
    $: monthPickers = [
        {
            id: 'start',
            prefix: 'From',
            label: 'Custom start month',
            value: customStartMonth,
            options: monthOptions,
            onSelect: selectStartMonth,
        },
        {
            id: 'end',
            prefix: 'to',
            label: 'Custom end month',
            value: customEndMonth,
            options: endMonthOptions,
            onSelect: selectEndMonth,
        },
    ];

    $: if (sortedMonths.length > 0 && (customStartMonth || customEndMonth)) {
        if (
            !sortedMonths.includes(customStartMonth) ||
            !sortedMonths.includes(customEndMonth) ||
            customStartMonth > customEndMonth
        ) {
            const fallback = getPresetCustomRange('all', sortedMonths, latestDateFromData);
            customStartMonth = fallback.start;
            customEndMonth = fallback.end;
        }
    }

    function selectPresetPeriod(period) {
        selectedPeriod = period;
        openDropdown = null;
    }

    function selectCustomPeriod() {
        if ((!hasUserSetCustomRange || !customStartMonth || !customEndMonth) && sortedMonths.length > 0) {
            const latest = latestDateFromData || new Date(sortedMonths[sortedMonths.length - 1]);
            const seeded = getPresetCustomRange(selectedPeriod, sortedMonths, latest);
            customStartMonth = seeded.start;
            customEndMonth = seeded.end;
        }
        selectedPeriod = 'custom';
        openDropdown = null;
    }

    async function toggleDropdown(which) {
        openDropdown = openDropdown === which ? null : which;
        if (openDropdown) {
            await tick();
            customRangeEl
                ?.querySelector(`[data-month-picker="${openDropdown}"] [aria-selected="true"]`)
                ?.scrollIntoView({ block: 'nearest' });
        }
    }

    function selectStartMonth(value) {
        customStartMonth = value;
        if (!customEndMonth || customEndMonth < value) {
            customEndMonth = value;
        }
        hasUserSetCustomRange = true;
        openDropdown = null;
    }

    function selectEndMonth(value) {
        customEndMonth = value;
        hasUserSetCustomRange = true;
        openDropdown = null;
    }

    function handleWindowClick(event) {
        if (openDropdown && !event.target?.closest?.(`[data-month-picker="${openDropdown}"]`)) {
            openDropdown = null;
        }
    }

    function handleWindowKeydown(event) {
        if (event.key === 'Escape' && openDropdown) {
            openDropdown = null;
        }
    }

    $: customRange = selectedPeriod === 'custom'
        ? { start: customStartMonth, end: customEndMonth }
        : null;
    $: customDateRange = formatCustomRangeLabel(customStartMonth, customEndMonth);
    $: selectedCustomMonthCount = customStartMonth && customEndMonth
        ? sortedMonths.filter((m) => m >= customStartMonth && m <= customEndMonth).length
        : 0;

    $: {
        if (data?.length > 0) {
            const months = $resultsStore.analysisMonths || [];
            const allDates = months.map(m => new Date(m)).sort((a, b) => b - a);

            if (allDates.length > 0) {
                const latest = allDates[0];
                const earliest = allDates[allDates.length - 1];
                
                latestDateFromData = latest;
                
                const startDate = earliest.toLocaleDateString('en-GB', { month: 'short', year: 'numeric' });
                const endDate = latest.toLocaleDateString('en-GB', { month: 'short', year: 'numeric' });
                
                latestMonth = latest.toLocaleDateString('en-GB', { month: 'short', year: 'numeric' });
                latestYear = latest.getFullYear().toString();
                
                currentFY = 'FYTD';
                dateRange = `${startDate}-${endDate}`;
                
                const twelveMonthsAgo = new Date(latest);
                twelveMonthsAgo.setMonth(twelveMonthsAgo.getMonth() - 11);
                const start12Months = twelveMonthsAgo.toLocaleDateString('en-GB', { month: 'short', year: 'numeric' });
                last12MonthsRange = `${start12Months} - ${latestMonth}`;
            }
        }
    }

    $: analysisScope = $resultsStore.scope || ANALYSIS_SCOPE.ALL;
    $: isFilteredScope = analysisScope === ANALYSIS_SCOPE.GROUP;
    $: totalsTableOrganisations = Array.isArray($resultsStore.inScopeTrusts)
        ? $resultsStore.inScopeTrusts
        : [];

    $: groupedData = processTableDataByMode(
        data, 
        selectedMode, 
        selectedPeriod, 
        $resultsStore.aggregatedData,
        latestDateFromData,
        $analyseOptions.selectedOrganisations || [],
        totalsTableOrganisations,
        $resultsStore.analysisMonths || [],
        $organisationSearchStore.regionsHierarchy || [],
        analysisScope,
        customRange
    );

    $: titleText = selectedMode === 'national' 
        ? getModeDisplayName('national', analysisScope)
        : `Total quantity by ${getModeDisplayName(selectedMode, analysisScope)}`;

    $: hasSelectedTrusts = $analyseOptions.selectedOrganisations && $analyseOptions.selectedOrganisations.length > 0;
    
    $: quantityColumnHeader = (() => {
        if (hasSelectedTrusts && selectedMode !== 'trust') {
            const count = $analyseOptions.selectedOrganisations?.length || 0;
            return count === 1 ? 'Quantity (selected trust)' : 'Quantity (selected trusts)';
        } else {
            return 'Quantity';
        }
    })();

    $: scopeFilterDescription = isFilteredScope
        ? formatScopeFilterDescription($resultsStore.scopeFilters || {})
        : '';
    $: inScopeTrustCount = totalsTableOrganisations.length;
    $: tableExplainerText = getTableExplainerText(selectedMode, {
        hasSelectedTrusts: hasSelectedTrusts,
        selectedTrustsCount: $analyseOptions.selectedOrganisations?.length || 0,
        selectedPeriod: selectedPeriod,
        latestMonth: latestMonth,
        latestYear: latestYear,
        dateRange: dateRange,
        customDateRange: customDateRange,
        scope: analysisScope,
        inScopeTrustCount,
        scopeFilterDescription
    });

    function handleDownloadCSV() {
        const latest = latestDateFromData || (sortedMonths.length ? new Date(sortedMonths[sortedMonths.length - 1]) : null);
        const activeRange = selectedPeriod === 'custom'
            ? { start: customStartMonth, end: customEndMonth }
            : getPresetCustomRange(selectedPeriod, sortedMonths, latest);
        const periodLabel = formatCustomRangeLabel(activeRange.start, activeRange.end);
        const csv = convertTotalsTableToCSV(groupedData, {
            mode: selectedMode,
            modeLabel: getModeDisplayName(selectedMode),
            quantityType,
            quantityColumnHeader,
            periodLabel,
        });
        const rangeSlug = !activeRange.start
            ? selectedPeriod
            : activeRange.start === activeRange.end
                ? activeRange.start.slice(0, 7)
                : `${activeRange.start.slice(0, 7)}_to_${activeRange.end.slice(0, 7)}`;
        downloadCSV(csv, `totals_${selectedMode}_${rangeSlug}.csv`);
    }

</script>

<svelte:window on:click={handleWindowClick} on:keydown={handleWindowKeydown} />

<div class="p-4">
    <div class="flex flex-col mb-4">
        <div class="flex flex-col sm:flex-row sm:justify-between sm:items-center gap-2">
            <div>
                <h3 class="text-xl font-semibold">
                    {titleText}
                </h3>
            </div>
            <div class="flex flex-wrap gap-2">
                <button
                    type="button"
                    class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                        {selectedPeriod === 'all' 
                            ? 'bg-oxford-600 text-white' 
                            : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                    aria-pressed={selectedPeriod === 'all'}
                    on:click={() => selectPresetPeriod('all')}
                >
                    {dateRange}
                </button>
                <button
                    type="button"
                    class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                        {selectedPeriod === 'latest_month' 
                            ? 'bg-oxford-600 text-white' 
                            : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                    aria-pressed={selectedPeriod === 'latest_month'}
                    on:click={() => selectPresetPeriod('latest_month')}
                >
                    {latestMonth}
                </button>
                <button
                    type="button"
                    class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                        {selectedPeriod === 'latest_year' 
                            ? 'bg-oxford-600 text-white' 
                            : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                    aria-pressed={selectedPeriod === 'latest_year'}
                    on:click={() => selectPresetPeriod('latest_year')}
                >
                    {latestYear}
                </button>
                <div class="relative inline-block group">
                    <button
                        type="button"
                        class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                            {selectedPeriod === 'last_12_months' 
                                ? 'bg-oxford-600 text-white' 
                                : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                        aria-pressed={selectedPeriod === 'last_12_months'}
                        on:click={() => selectPresetPeriod('last_12_months')}
                    >
                        {last12MonthsRange}
                    </button>
                    <div class="absolute z-10 scale-0 transition-all duration-100 origin-bottom transform 
                                group-hover:scale-100 w-[200px] -translate-x-full left-full bottom-8 mb-1 
                                rounded-md shadow-lg bg-white ring-1 ring-black/5 p-4
                                max-w-[calc(100vw-2rem)]">
                        <p class="text-sm text-gray-500">
                            Last 12 months: {last12MonthsRange}
                        </p>
                    </div>
                </div>
                <div class="relative inline-block group">
                    <button
                        type="button"
                        class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                            {selectedPeriod === 'current_fy' 
                                ? 'bg-oxford-600 text-white' 
                                : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                        aria-pressed={selectedPeriod === 'current_fy'}
                        on:click={() => selectPresetPeriod('current_fy')}
                    >
                        {currentFY}
                    </button>
                    <div class="absolute z-10 scale-0 transition-all duration-100 origin-bottom transform 
                                group-hover:scale-100 w-[200px] -translate-x-full left-full bottom-8 mb-1 
                                rounded-md shadow-lg bg-white ring-1 ring-black/5 p-4
                                max-w-[calc(100vw-2rem)]">
                        <p class="text-sm text-gray-500">
                            Financial Year to Date: April {latestMonth ? 
                                new Date(latestMonth).getMonth() >= 3 ? 
                                    new Date(latestMonth).getFullYear() : 
                                    new Date(latestMonth).getFullYear() - 1
                                : ''} - {latestMonth}
                        </p>
                    </div>
                </div>
                {#if monthOptions.length > 0}
                    <button
                        type="button"
                        class="px-3 py-1 rounded-full text-sm font-medium transition-colors
                            {selectedPeriod === 'custom' 
                                ? 'bg-oxford-600 text-white' 
                                : 'bg-gray-100 text-gray-700 hover:bg-gray-200'}"
                        aria-pressed={selectedPeriod === 'custom'}
                        on:click={selectCustomPeriod}
                    >
                        Custom
                    </button>
                {/if}
            </div>
        </div>
        {#if selectedPeriod === 'custom' && monthOptions.length > 0}
            <div
                bind:this={customRangeEl}
                class="mt-3 flex w-fit max-w-full flex-wrap items-center gap-x-3 gap-y-2 rounded border border-gray-200 bg-gray-50 px-3 py-2 text-sm sm:self-end"
                role="group"
                aria-label="Custom date range"
            >
                {#each monthPickers as picker (picker.id)}
                    {@const selectedLabel = picker.options.find((o) => o.value === picker.value)?.label || ''}
                    <div class="inline-flex items-center gap-2">
                        <span class="font-medium text-gray-700">{picker.prefix}</span>
                        <div class="relative" data-month-picker={picker.id}>
                            <button
                                type="button"
                                class="dropdown-arrow inline-flex min-w-[7.5rem] items-center rounded-md border border-gray-300 bg-white py-1.5 pl-2.5 pr-8 text-left text-sm text-gray-700 hover:border-gray-400 focus:border-oxford-500 focus:outline-hidden focus:ring-2 focus:ring-oxford-500"
                                aria-label={picker.label}
                                aria-haspopup="listbox"
                                aria-expanded={openDropdown === picker.id}
                                on:click={() => toggleDropdown(picker.id)}
                            >
                                <span class="truncate">{selectedLabel}</span>
                            </button>
                            {#if openDropdown === picker.id}
                                <div
                                    class="absolute left-0 top-full z-30 mt-1 max-h-60 min-w-full overflow-y-auto rounded-md border border-gray-200 bg-white py-1 shadow-lg"
                                    role="listbox"
                                    aria-label={`${picker.label} options`}
                                >
                                    {#each picker.options as option (option.value)}
                                        <button
                                            type="button"
                                            role="option"
                                            aria-selected={option.value === picker.value}
                                            class="flex w-full items-center justify-between whitespace-nowrap px-3 py-1.5 text-left text-sm transition-colors
                                                {option.value === picker.value
                                                    ? 'bg-oxford-50 font-medium text-oxford-700'
                                                    : 'text-gray-700 hover:bg-gray-50'}"
                                            on:click={() => picker.onSelect(option.value)}
                                        >
                                            <span>{option.label}</span>
                                            {#if option.value === picker.value}
                                                <svg class="ml-2 h-4 w-4 shrink-0 text-oxford-600" viewBox="0 0 20 20" fill="currentColor" aria-hidden="true">
                                                    <path fill-rule="evenodd" d="M16.704 4.153a.75.75 0 01.143 1.052l-8 10.5a.75.75 0 01-1.127.075l-4.5-4.5a.75.75 0 011.06-1.06l3.894 3.893 7.48-9.817a.75.75 0 011.05-.143z" clip-rule="evenodd" />
                                                </svg>
                                            {/if}
                                        </button>
                                    {/each}
                                </div>
                            {/if}
                        </div>
                    </div>
                {/each}
                {#if selectedCustomMonthCount > 0}
                    <span class="text-xs text-gray-500">
                        ({selectedCustomMonthCount} {selectedCustomMonthCount === 1 ? 'month' : 'months'})
                    </span>
                {/if}
            </div>
        {/if}
    </div>
    
    <div class="mb-4 flex flex-col sm:flex-row sm:items-center sm:justify-between gap-2">
        <p class="text-sm text-gray-700">
            {@html tableExplainerText}
        </p>
        {#if groupedData.length > 0}
            <button
                type="button"
                on:click={handleDownloadCSV}
                class="shrink-0 self-start sm:self-center inline-flex items-center gap-1.5 px-3 py-1.5 text-sm font-medium text-oxford-600 bg-white border border-oxford-200 rounded-md hover:bg-oxford-50 hover:border-oxford-300 transition-colors focus:outline-hidden focus:ring-2 focus:ring-offset-2 focus:ring-oxford-400"
            >
                <svg xmlns="http://www.w3.org/2000/svg" fill="none" viewBox="0 0 24 24" stroke-width="1.5" stroke="currentColor" class="w-4 h-4" aria-hidden="true">
                    <path stroke-linecap="round" stroke-linejoin="round" d="M3 16.5v2.25A2.25 2.25 0 005.25 21h13.5A2.25 2.25 0 0021 18.75V16.5M16.5 12L12 16.5m0 0L7.5 12m4.5 4.5V3" />
                </svg>
                Download CSV
            </button>
        {/if}
    </div>
    
    <div class="overflow-x-auto">
        <div class="max-h-96 overflow-y-auto relative">
            <table class="min-w-full bg-white border border-gray-300 shadow-xs rounded-lg overflow-hidden">
                <thead class="bg-gray-200 text-gray-600 text-sm leading-normal sticky top-0 z-10">
                    <tr>
                        {#if selectedMode !== 'national'}
                            <th class="py-3 px-6 text-left">
                                {getModeDisplayName(selectedMode)}
                            </th>
                        {/if}
                        {#if selectedMode !== 'unit'}
                            <th class="py-3 px-6 text-left">Unit</th>
                        {/if}
                        <th class="py-3 px-6 text-right">
                            {quantityColumnHeader}
                        </th>
                    </tr>
                </thead>
                <tbody class="text-gray-600 text-sm">
                    {#each groupedData as group}
                        {@const nonZeroUnits = group.units?.filter(u => (u.quantity || 0) > 0) ?? []}
                        {#if group.isNote}
                            <tr class="border-b border-gray-200">
                                {#if selectedMode !== 'national'}
                                    <td class="py-3 px-6 text-left text-gray-500 italic pl-12">
                                        {group.key}
                                    </td>
                                {/if}
                                {#if selectedMode !== 'unit'}
                                    <td class="py-3 px-6 text-left">-</td>
                                {/if}
                                <td class="py-3 px-6 text-right">-</td>
                            </tr>
                        {:else if quantityType === 'DDD'}
                            <tr class="border-b border-gray-200 hover:bg-gray-100 
                                {group.isSubtotal ? (group.section === 'selected' ? 'bg-green-50 font-semibold' : 'bg-blue-50 font-semibold') : ''}">
                                {#if selectedMode !== 'national'}
                                    <td class="py-3 px-6 text-left">
                                        <span>{group.key}</span>
                                    </td>
                                {/if}
                                {#if selectedMode !== 'unit'}
                                    <td class="py-3 px-6 text-left">
                                        {group.units[0]?.unit || 'DDD'}
                                    </td>
                                {/if}
                                <td class="py-3 px-6 text-right">
                                    {formatNumber(group.total)}
                                </td>
                            </tr>
                        {:else if nonZeroUnits.length <= 1}
                            {@const displayUnit = (nonZeroUnits[0] ?? group.units[0])?.unit || '-'}
                            <tr class="border-b border-gray-200 hover:bg-gray-100 
                                {group.isSubtotal ? (group.section === 'selected' ? 'bg-green-50 font-semibold' : 'bg-blue-50 font-semibold') : ''}">
                                {#if selectedMode !== 'national'}
                                    <td class="py-3 px-6 text-left">
                                        <span>{group.key}</span>
                                    </td>
                                {/if}
                                {#if selectedMode !== 'unit'}
                                    <td class="py-3 px-6 text-left">
                                        {displayUnit}
                                    </td>
                                {/if}
                                <td class="py-3 px-6 text-right">
                                    {formatNumber(nonZeroUnits[0]?.quantity ?? group.total, displayUnit)}
                                </td>
                            </tr>
                        {:else}
                            <tr class="border-b border-gray-200 hover:bg-gray-100 font-bold 
                                {group.isSubtotal ? (group.section === 'selected' ? 'bg-green-50 font-semibold' : 'bg-blue-50 font-semibold') : ''}">
                                {#if selectedMode !== 'national'}
                                    <td class="py-3 px-6 text-left" rowspan={nonZeroUnits.length + 1}>
                                        <span>{group.key}</span>
                                    </td>
                                {/if}
                                {#if selectedMode !== 'unit'}
                                    <td class="py-3 px-6 text-left">All units</td>
                                {/if}
                                <td class="py-3 px-6 text-right">
                                    {formatNumber(group.total)}
                                </td>
                            </tr>
                            {#each nonZeroUnits as unitData}
                                <tr class="border-b border-gray-200 hover:bg-gray-100">
                                    {#if selectedMode !== 'unit'}
                                        <td class="py-3 px-6 text-left">{unitData.unit}</td>
                                    {/if}
                                    <td class="py-3 px-6 text-right">
                                        {formatNumber(unitData.quantity, unitData.unit)}
                                    </td>
                                </tr>
                            {/each}
                        {/if}
                    {/each}
                </tbody>
            </table>
        </div>
    </div>
</div>
