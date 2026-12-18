<script>
  import { createEventDispatcher } from 'svelte';
  import { onMount } from 'svelte';

  import Highcharts from '../../utils/highchartsInit.js';
  import { Chart} from '@highcharts/svelte';
  import { chartStore } from '../../stores/chartStore.js';
  import { exportAnalysisDataToCSV, exportMeasureDataToCSV } from '../../utils/csvExport.js';
  import { createChartAnnotations, getXAxisRange } from '../../utils/chartAnnotations.js';
  import {
    parseProvisionalDateRange,
    getProvisionalBandBounds,
    createProvisionalPlotBand,
    createProvisionalPlotLine,
    isTimestampProvisional,
    filterProvisionalData
  } from '../../utils/provisionalData.js';
  import {
    EXPORT_CHART_WIDTH,
    EXPORT_MIN_HEIGHT,
    EXPORT_LEGEND_OPTIONS,
    resizeChartForExportLegend
  } from '../../utils/chartExport.js';
  import Modal from './Modal.svelte';

  const dispatch = createEventDispatcher();

  export let data = { labels: [], datasets: [] };
  export let mode = 'trust';
  export let yAxisLabel = '';
  export let store = chartStore;
  export let formatTooltipContent = null;
  export let chartOptions = {};
  export let annotations = '[]';
  export let provisionalDateRange = null;
  export let exportData = null;

  const LEGEND_TITLE_BY_MODE = {
    trust: 'NHS Trust',
    icb: 'ICB',
    region: 'Region',
    product: 'Product',
    productGroup: 'Product Group',
    unit: 'Unit',
    ingredient: 'Ingredient'
  };
  $: legendTitle = LEGEND_TITLE_BY_MODE[mode] || undefined;

  let showAnnotations = true;
  let showProvisionalData = true;
  let showProvisionalShading = true;
  let showDownloadModal = false;

  $: config.visibleItems = new Set(data.datasets.map(d => d.label));

  $: ({ 
    data = { labels: [], datasets: [] }, 
    zoomState = { xDomain: null, yDomain: null, isZoomedIn: false }, 
    dimensions = { height: 400, margin: { top: 10, right: 20, bottom: 30, left: 50 } }, 
    config = { 
      visibleItems: new Set(),
      yAxisRange: null
    } 
  } = $store || {});

  $: fullXAxisRange = getXAxisRange(data?.labels);
  $: parsedProvisionalRange = parseProvisionalDateRange(provisionalDateRange);
  $: provisionalBounds = getProvisionalBandBounds(parsedProvisionalRange, fullXAxisRange);
  $: hasProvisionalData = Boolean(provisionalBounds);

  $: displayData = (!showProvisionalData && hasProvisionalData)
    ? filterProvisionalData(data, parsedProvisionalRange)
    : data;

  $: visibleDatasets = displayData?.datasets?.filter(dataset => {
    if (dataset.hidden) return false;
    if (dataset.alwaysVisible) return true;
    return config.visibleItems.has(dataset.label);
  });

  $: shouldUseBoost = visibleDatasets && visibleDatasets.length > 20 && 
                    config.mode !== 'trust';

  $: xAxisRange = showProvisionalData ? fullXAxisRange : getXAxisRange(displayData?.labels);

  $: shouldShowProvisionalShading = showProvisionalData && showProvisionalShading && hasProvisionalData;
  $: provisionalPlotBands = shouldShowProvisionalShading
    ? createProvisionalPlotBand(provisionalBounds)
    : [];
  $: provisionalPlotLines = shouldShowProvisionalShading
    ? createProvisionalPlotLine(provisionalBounds, fullXAxisRange)
    : [];

  $: chartAnnotations = showAnnotations
    ? createChartAnnotations(annotations, config.yAxisRange || [0, 100], xAxisRange)
    : [];
  
  function toggleAnnotations() {
    showAnnotations = !showAnnotations;
  }

  function toggleProvisionalData() {
    showProvisionalData = !showProvisionalData;
  }

  function toggleProvisionalShading() {
    showProvisionalShading = !showProvisionalShading;
  }
  
  function handleDownloadCSV() {
    if (!exportData) {
      console.warn('No export data available');
      return;
    }
    showDownloadModal = true;
  }

  function confirmDownload() {
    if (!exportData) return;

    try {
      if (exportData.type === 'measure') {
        exportMeasureDataToCSV(exportData);
      } else {
        exportAnalysisDataToCSV(
          exportData.data,
          exportData.excludedVmps,
          exportData.selectedTrusts,
          exportData.percentilesData,
          null, // filename
          exportData.months || [],
          exportData.allOrganisations || null
        );
      }

      if (typeof window !== 'undefined' && window.plausible) {
        window.plausible('Chart Download', {
          props: {
            download_type: 'raw_data'
          }
        });
      }

      showDownloadModal = false;
    } catch (error) {
      console.error('Failed to download CSV:', error);
      alert('Could not download file. Please try again.');
    }
  }

  $: exportMenuItems = [
    'downloadPNG',
    {
      text: 'Download Chart Data',
      onclick: function () {
        if (typeof window !== 'undefined' && window.plausible) {
          window.plausible('Chart Download', {
            props: {
              download_type: 'chart_data'
            }
          });
        }
        this.downloadCSV();
      }
    },
    ...(exportData ? [{
      text: 'Download Raw Data',
      onclick: () => {
        handleDownloadCSV();
      }
    }] : []),
    {
      text: 'View in full screen',
      onclick: function () {
        this.fullscreen.toggle();
      }
    },
    ...(annotations !== '[]' ? [{
      text: showAnnotations ? 'Hide annotations' : 'Show annotations',
      onclick: () => {
        toggleAnnotations();
      }
    }] : []),
    ...(hasProvisionalData ? [{
      text: showProvisionalData ? 'Hide provisional data' : 'Show provisional data',
      onclick: () => {
        toggleProvisionalData();
      }
    }] : [])
  ];

  $: finalChartOptions = {
    ...chartOptions,
    chart: {
      type: 'line',
      height: 600,
      backgroundColor: '#ffffff',
      plotBackgroundColor: '#ffffff',
      zoomType: 'xy',
      panning: true,
      panKey: 'shift',
      accessibility: { enabled: true },
      resetZoomButton: {
        position: {
          align: 'right',
          verticalAlign: 'top',
          x: -10,
          y: 10
        },
        theme: {
          fill: '#2563eb',
          stroke: '#1e40af',
          r: 4,
          states: {
            hover: {
              fill: '#1d4ed8',
              stroke: '#1e3a8a'
            }
          },
          style: {
            color: '#ffffff',
            fontWeight: 'bold'
          }
        }
      },
      selectionMarkerFill: 'rgba(37, 99, 235, 0.4)',
      style: {
        cursor: 'crosshair'
      },
      events: {
        selection: (event) => {
          if (event.resetSelection) {
            store.resetZoom();
            dispatch('zoomChange', {
              xDomain: null,
              yDomain: null
            });
            return;
          }
          
          store.updateZoom(event.xAxis[0].min, event.xAxis[0].max);
          dispatch('zoomChange', {
            xDomain: [event.xAxis[0].min, event.xAxis[0].max],
            yDomain: [event.yAxis[0].min, event.yAxis[0].max]
          });
        },
        pan: function(event) {
          store.updateZoom(
            event.target.xAxis[0].min,
            event.target.xAxis[0].max
          );
          dispatch('zoomChange', {
            xDomain: [event.target.xAxis[0].min, event.target.xAxis[0].max],
            yDomain: [event.target.yAxis[0].min, event.target.yAxis[0].max]
          });
        },
        getSVG: function(event) {
          resizeChartForExportLegend(event.chartCopy);
        }
      },
      spacingRight: 20,
      spacingBottom: 40,
      boost: shouldUseBoost ? {
        enabled: true,
        useGPUTranslations: true,
        usePreallocated: true,
        seriesThreshold: 20,
        allowForce: true
      } : {
        enabled: false
      }
    },
    title: {
      text: undefined
    },
    legend: {
      enabled: true,
      title: {
        text: legendTitle,
        style: { fontSize: '12px', fontWeight: 600, color: '#374151' }
      },
      align: 'right',
      verticalAlign: 'top',
      layout: 'vertical',
      maxHeight: 500,
      navigation: {
        activeColor: '#2563eb',
        animation: false,
        arrowSize: 12,
        inactiveColor: '#94a3b8',
        style: {
          fontWeight: 'bold',
          color: '#333',
          fontSize: '14px'
        }
      },
      itemStyle: {
        fontSize: '14px',
        fontWeight: 'normal',
        color: '#1f2937',
        cursor: 'pointer',
        textOverflow: 'ellipsis',
        width: '180px'
      },
      itemHoverStyle: {
        color: '#111827'
      },
      itemHiddenStyle: {
        color: '#94a3b8'
      },
      useHTML: true,
      backgroundColor: '#ffffff',
      borderWidth: 0,
      y: 30,
      symbolWidth: 20,
      symbolHeight: 12,
    },
    responsive: {
      rules: [{
        condition: {
          maxWidth: 960
        },
        chartOptions: {
          chart: {
            height: 650,
            spacingBottom: 40
          },
          legend: {
            title: {
              text: legendTitle,
              style: { fontSize: '12px', fontWeight: 600, color: '#374151' }
            },
            align: 'left',
            x: 80,
            verticalAlign: 'bottom',
            layout: 'horizontal',
            maxHeight: 180,
            y: 40,
            itemStyle: {
              width: 120
            },
            itemWidth: 160,
            itemMarginTop: 4,
            itemMarginBottom: 4,
            padding: 20
          }
        }
      }]
    },
    xAxis: {
      type: 'datetime',
      minRange: 30 * 24 * 3600 * 1000,
      tickPixelInterval: 100,
      title: {
        style: {
          color: '#4b5563'
        }
      },
      labels: {
        style: {
          fontSize: '14px',
          color: '#4b5563'
        }
      },
      gridLineWidth: 1,
      gridLineColor: '#e5e7eb',
      plotBands: provisionalPlotBands,
      plotLines: provisionalPlotLines
    },
    yAxis: {
      min: 0,
      minRange: 0.001,
      ...chartOptions.yAxis,
      tickAmount: undefined,
      tickInterval: undefined,
      title: {
        text: config.yAxisLabel || yAxisLabel,
        style: {
          fontSize: '16px',
          color: '#4b5563'
        }
      },
      labels: {
        style: {
          fontSize: '14px',
          color: '#4b5563'
        },
        formatter: function() {
          if (config.yAxisTickFormat) {
            return config.yAxisTickFormat(this.value, this.axis.max - this.axis.min);
          }
          
          // Get the axis range based on current view
          const range = this.axis.max - this.axis.min;
          
          // Determine decimal places based on range
          let decimals = 1;
          if (range <= 0.1) decimals = 3;
          else if (range <= 1) decimals = 2;
          
          return `${this.value.toFixed(decimals)}%`;
        }
      },
      gridLineWidth: 1,
      gridLineColor: '#e5e7eb'
    },
    tooltip: {
      shared: false,
      useHTML: true,
      backgroundColor: '#ffffff',
      borderColor: '#d1d5db',
      style: {
        color: '#111827'
      },
      snap: 10,
      distance: 20,
      hideDelay: 0,
      positioner: function (labelWidth, labelHeight, point) {
        const chart = this.chart;
        const plotLeft = chart.plotLeft;
        const plotRight = chart.plotLeft + chart.plotWidth;
        const plotTop = chart.plotTop;
        const plotBottom = chart.plotTop + chart.plotHeight;
        
        let x = point.plotX + plotLeft - (labelWidth / 2);
        let y = point.plotY + plotTop;

      
        if (x + labelWidth > plotRight) {
          x = plotRight - labelWidth - 10;
        }
        
        if (x < plotLeft) {
          x = plotLeft + 10;
        }

        if (y + labelHeight > plotBottom) {
          y = y - labelHeight - 10;
        } else {
          y = y + 10;
        }
        y = Math.max(plotTop, Math.min(plotBottom - labelHeight, y));

        return {
          x: x,
          y: y
        };
      },
      formatter: function() {
        if (!formatTooltipContent) return false;
        
        if (this.series.type === 'arearange') return false;
        
        if (this.point.dist > 20) return false;

        // Boost mode omits point.index; resolve from series data.
        let index = this.point.index;
        if (typeof index !== 'number') {
          const seriesData = this.series.userOptions?.data ?? this.series.options?.data;
          if (Array.isArray(seriesData)) {
            index = seriesData.findIndex((d) => {
              if (Array.isArray(d)) return d[0] === this.x;
              if (d && typeof d === 'object') return d.x === this.x;
              return false;
            });
          }
        }
        if (typeof index !== 'number' || index < 0) {
          index = undefined;
        }
        
        const point = {
          date: this.x,
          value: this.y,
          dataset: {
            label: this.series.name,
            isProduct: this.series.options.isProduct,
            isOrganisation: this.series.options.isOrganisation,
            isProductGroup: this.series.options.isProductGroup,
            isUnit: this.series.options.isUnit,
            isIngredient: this.series.options.isIngredient,
            numerator: this.series.options.numerator,
            denominator: this.series.options.denominator
          },
          index
        };
        
        const tooltipHtml = formatTooltipContent(point)
          .map(item => {
            if (item.text) {
              return `<div class="${item.class || ''}">${item.text}</div>`;
            }
            return `<div class="tooltip-row">${item.label}: ${item.value}</div>`;
          })
          .join('');

        if (showProvisionalData && isTimestampProvisional(this.x, parsedProvisionalRange)) {
          return `${tooltipHtml}<div class="tooltip-row" style="color: #b45309; font-size: 11px; margin-top: 3px;">Provisional data</div>`;
        }
        return tooltipHtml;
      }
    },
    plotOptions: {
      series: {
        animation: false,
        findNearestPointBy: 'xy',
        stickyTracking: false,
        marker: {
          enabled: shouldUseBoost ? false : false
        },
        states: {
          hover: {
            enabled: true,
            brightness: function() {
              return this.type === 'arearange' ? 0 : 0.1;
            }
          },
          inactive: {
            opacity: 1
          }
        },
        point: {
          events: {
            mouseOver: function() {
              if (this.dist > 20 || this.series.type === 'arearange') {
                this.series.chart.tooltip.hide();
              }
            }
          }
        },
        boostThreshold: shouldUseBoost ? 1 : 2000,
        cropThreshold: shouldUseBoost ? 1000 : 300,
        turboThreshold: shouldUseBoost ? 1000 : 1000
      },
      line: {
        lineWidth: shouldUseBoost ? 1 : 2,
        marker: {
          enabled: false,
          radius: shouldUseBoost ? 2 : 3
        }
      },
      arearange: {
        states: {
          hover: {
            enabled: false
          },
          inactive: {
            opacity: 1
          }
        }
      }
    },
    series: [
      ...(showProvisionalData && hasProvisionalData ? [{
        id: 'provisional-data-legend',
        name: 'Provisional data',
        type: 'arearange',
        data: [],
        color: 'rgba(245, 158, 11, 0.28)',
        fillOpacity: 1,
        lineWidth: 0,
        visible: showProvisionalShading,
        showInLegend: true,
        legendIndex: -1,
        enableMouseTracking: false,
        includeInDataExport: false,
        boostThreshold: 0,
        events: {
          legendItemClick: function(e) {
            e.preventDefault();
            toggleProvisionalShading();
            return false;
          }
        }
      }] : []),
      ...visibleDatasets.map(dataset => ({
        name: dataset.label,
        type: dataset.isRange ? 'arearange' : 'line',
        data: dataset.isRange 
          ? dataset.data.map((y, i) => [
              new Date(displayData.labels[i]).getTime(),
              y.lower,
              y.upper
            ])
          : dataset.data.map((y, i) => [
              new Date(displayData.labels[i]).getTime(),
              y
            ]),
        isProduct: dataset.isProduct,
        isOrganisation: dataset.isOrganisation,
        isProductGroup: dataset.isProductGroup,
        isUnit: dataset.isUnit,
        isIngredient: dataset.isIngredient,
        numerator: dataset.numerator,
        denominator: dataset.denominator,
        color: dataset.color,
        fillOpacity: dataset.fillOpacity,
        lineWidth: dataset.isRange ? 0 : (dataset.strokeWidth || 2),
        visible: !dataset.hidden,
        showInLegend: true,
        zIndex: dataset.isRange ? 1 : 2,
        events: {
          legendItemClick: function(e) {
            if (dataset.alwaysVisible) {
              e.preventDefault();
              return false;
            }
          }
        }
      }))
    ],
    annotations: chartAnnotations,
    credits: {
      enabled: true,
      useHTML: true,
      text: '<a href="/about/#citation" target="_blank" rel="noopener noreferrer" style="color: #666666; text-decoration: underline; font-size: 12px;">How do I cite this?</a> | <a href="https://www.highcharts.com" target="_blank" rel="noopener noreferrer" style="color: #666666; text-decoration: underline; font-size: 12px;">Highcharts.com</a>',
      href: '',
      position: {
        align: 'right',
        verticalAlign: 'bottom',
        x: -20,
        y: -4
      },
      style: {
        fontSize: '10px',
        color: '#666666'
      }
    },
    exporting: {
      enabled: true,
      filename: 'openprescribing-hospitals-chart',
      buttons: {
        contextButton: {
          symbolStroke: '#374151',
          symbolFill: '#374151',
          theme: {
            fill: '#ffffff',
            stroke: 'transparent',
            r: 4,
            states: {
              hover: {
                fill: '#f3f4f6',
                stroke: 'transparent'
              },
              select: {
                fill: '#e5e7eb',
                stroke: 'transparent'
              }
            }
          },
          menuItems: exportMenuItems
        }
      },
      csv: {
        dateFormat: '%Y-%m-%d',
        decimalPoint: '.',
        itemDelimiter: ',',
        lineDelimiter: '\n'
      },
      chartOptions: {
        chart: {
          width: EXPORT_CHART_WIDTH,
          height: EXPORT_MIN_HEIGHT
        },
        xAxis: {
          plotBands: shouldShowProvisionalShading
            ? createProvisionalPlotBand(provisionalBounds, { includeLabel: false })
            : []
        },
        legend: EXPORT_LEGEND_OPTIONS,
        credits: {
          enabled: true,
          useHTML: true,
          text: '<a href="/about/#citation" target="_blank" rel="noopener noreferrer" style="color: #666666; text-decoration: underline; font-size: 12px;">How do I cite this?</a> | <a href="https://www.highcharts.com" target="_blank" rel="noopener noreferrer" style="color: #666666; text-decoration: underline; font-size: 12px;">Highcharts.com</a>',
          href: '',
          position: {
            align: 'right',
            verticalAlign: 'bottom',
            x: -20,
            y: -4
          },
          style: {
            fontSize: '10px',
            color: '#666666'
          }
        }
      },
      fallbackToExportServer: false
    }
  };

  $: if ($store.zoomState.xDomain && $store.zoomState.yDomain) {
    finalChartOptions.xAxis.min = $store.zoomState.xDomain[0];
    finalChartOptions.xAxis.max = $store.zoomState.xDomain[1];
    finalChartOptions.yAxis.min = $store.zoomState.yDomain[0];
    finalChartOptions.yAxis.max = $store.zoomState.yDomain[1];
  }

  let isTouchDevice = false;
  let chartWrapperEl;
  let infoPopover = null;
  let hideInfoTimer;

  function openInfoPopover(trigger) {
    clearTimeout(hideInfoTimer);
    const wrap = chartWrapperEl.getBoundingClientRect();
    const rect = trigger.getBoundingClientRect();
    infoPopover = {
      left: Math.max(8, rect.right - wrap.left - 260),
      bottom: wrap.height - (rect.top - wrap.top) + 8
    };
  }

  function handleChartPointer(event) {
    const trigger = event.target?.closest?.('.provisional-info-icon');
    if (!trigger) return;
    if (event.type === 'mouseover' || event.type === 'focusin') {
      openInfoPopover(trigger);
    } else if (event.type === 'mouseout' || event.type === 'focusout') {
      hideInfoTimer = setTimeout(() => { infoPopover = null; }, 150);
    } else if (event.type === 'mousedown') {
      event.stopPropagation();
    } else if (event.type === 'click') {
      event.preventDefault();
      event.stopPropagation();
      infoPopover ? (infoPopover = null) : openInfoPopover(trigger);
    }
  }
  
  onMount(() => {
    isTouchDevice = ('ontouchstart' in window) || 
                   (navigator.maxTouchPoints > 0) || 
                   (navigator.msMaxTouchPoints > 0);
  });
</script>

<!-- svelte-ignore a11y_no_static_element_interactions -->
<div
  class="relative w-full"
  style="height: {dimensions.height}px"
  bind:this={chartWrapperEl}
  on:mouseover={handleChartPointer}
  on:mouseout={handleChartPointer}
  on:focusin={handleChartPointer}
  on:focusout={handleChartPointer}
  on:mousedown|capture={handleChartPointer}
  on:click|capture={handleChartPointer}
  on:keydown={(e) => { if (e.key === 'Escape') infoPopover = null; }}
>
  <div class="px-3 py-1 text-sm text-gray-700 flex justify-end">
    <div class="flex items-center gap-3">
      <svg xmlns="http://www.w3.org/2000/svg" class="h-4 w-4 text-amber-500" viewBox="0 0 20 20" fill="currentColor">
        <path d="M11 3a1 1 0 10-2 0v1a1 1 0 102 0V3zM15.657 5.757a1 1 0 00-1.414-1.414l-.707.707a1 1 0 001.414 1.414l.707-.707zM18 10a1 1 0 01-1 1h-1a1 1 0 110-2h1a1 1 0 011 1zM5.05 6.464A1 1 0 106.464 5.05l-.707-.707a1 1 0 00-1.414 1.414l.707.707zM5 10a1 1 0 01-1 1H3a1 1 0 110-2h1a1 1 0 011 1zM8 16v-1h4v1a2 2 0 11-4 0zM12 14c.015-.34.208-.646.477-.859a4 4 0 10-4.954 0c.27.213.462.519.476.859h4.002z" />
      </svg>
      {#if isTouchDevice}
        <span>Pinch to zoom, two-finger drag to pan</span>
      {:else}
        <span>Click and drag to zoom, <kbd class="px-1.5 py-0.5 bg-gray-100 border border-gray-300 rounded text-xs">Shift</kbd> + drag to pan</span>
      {/if}
    </div>
  </div>
  <Chart options={finalChartOptions} highcharts={Highcharts} />

  {#if infoPopover}
    <div
      role="tooltip"
      class="absolute z-20 w-[260px] rounded-md shadow-lg bg-white ring-1 ring-black/10 p-3 text-left text-xs text-gray-600 leading-relaxed"
      style="left: {infoPopover.left}px; bottom: {infoPopover.bottom}px;"
      on:mouseenter={() => clearTimeout(hideInfoTimer)}
      on:mouseleave={() => { infoPopover = null; }}
    >
      <strong class="font-semibold text-gray-800">Provisional data:</strong>
      Recent months are subject to change as NHS Trusts update historical submissions. You can hide provisional data via the chart menu (☰). See
      <a href="/faq/#what-is-provisional-data" class="underline font-semibold text-gray-800 hover:text-oxford-600" target="_blank" rel="noopener noreferrer">the FAQs</a>
      for more details.
    </div>
  {/if}
</div>

<Modal
  bind:isOpen={showDownloadModal}
  title={exportData?.type === 'measure' ? 'Download Measure Data' : 'Download Analysis Data'}
  size="md"
>
  <div class="space-y-4">
    <div class="text-sm text-gray-700">
      <p class="mb-3">
        {#if exportData?.type === 'measure'}
          You are about to download the raw data for this measure.
        {:else}
          You are about to download the raw data for your selected analysis.
        {/if}
      </p>

      <div class="bg-blue-50 border-l-4 border-blue-400 p-3 mb-4">
        <div class="text-sm">
          <p class="font-medium text-blue-800 mb-2">Data Attribution:</p>
          <div class="text-blue-700 text-xs space-y-1">
            <p>You are welcome to use this data in your academic output with attribution. Please cite:</p>
            <p>Fisher L, Wood C, Brown A, Croker R, Black S, Curtis HJ, et al. OpenPrescribing Hospitals, an Open Access Analytics Platform for Hospital Medicines Use in England: Development and Implementation Study. JMIR Form Res. 2026;10:e92041. <a href="https://doi.org/10.2196/92041" class="underline" target="_blank" rel="noopener noreferrer">https://doi.org/10.2196/92041</a>.</p>
            <p class="mt-2">If you use data or images from this site online or in a report, please link back to us. Your readers will then be able to see live updates to the data you are interested in, and explore other queries for themselves.</p>
          </div>
        </div>
      </div>
    </div>
  </div>

  <div slot="actions" class="flex justify-end gap-3">
    <button
      type="button"
      class="px-4 py-2 text-sm font-medium text-gray-700 bg-white border border-gray-300 rounded-md hover:bg-gray-50 focus:outline-hidden focus:ring-2 focus:ring-offset-2 focus:ring-blue-500"
      on:click={() => showDownloadModal = false}
    >
      Cancel
    </button>
    <button
      type="button"
      class="px-4 py-2 text-sm font-medium text-white bg-blue-600 border border-transparent rounded-md hover:bg-blue-700 focus:outline-hidden focus:ring-2 focus:ring-offset-2 focus:ring-blue-500"
      on:click={confirmDownload}
    >
      Download
    </button>
  </div>
</Modal>

<style>
  :global(.tooltip) {
    font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
  }

  :global(.tooltip .font-medium) {
    font-weight: 600;
    font-size: 14px;
    margin-bottom: 2px;
  }

  :global(.tooltip .text-base) {
    font-size: 14px;
    line-height: 1.2;
  }

  :global(.tooltip .text-gray-600) {
    color: #4B5563;
  }

  :global(.tooltip .tooltip-row) {
    line-height: 1.1;
    margin-bottom: 1px;
  }

  :global(.tooltip .tooltip-row:last-child) {
    margin-bottom: 0;
  }

  :global(.provisional-info-icon) {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    width: 15px;
    height: 15px;
    border-radius: 9999px;
    background: rgba(180, 83, 9, 0.65);
    color: #ffffff;
    font-size: 10px;
    font-weight: 700;
    line-height: 1;
    cursor: pointer;
    pointer-events: auto;
  }

  :global(.provisional-info-icon:hover) {
    background: #92400e;
  }
</style>
