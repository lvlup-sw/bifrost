/**
 * Tree-shaken Apache ECharts setup, theme tokens, formatters, and responsive mount helper.
 */
import * as echarts from 'echarts/core';
import { BarChart, CustomChart, LineChart, ScatterChart } from 'echarts/charts';
import {
  DataZoomComponent,
  GridComponent,
  LegendComponent,
  MarkLineComponent,
  TitleComponent,
  ToolboxComponent,
  TooltipComponent,
} from 'echarts/components';
import { CanvasRenderer } from 'echarts/renderers';
import type { EChartsCoreOption, EChartsType } from 'echarts/core';

echarts.use([
  BarChart,
  ScatterChart,
  LineChart,
  CustomChart,
  GridComponent,
  TooltipComponent,
  LegendComponent,
  DataZoomComponent,
  ToolboxComponent,
  MarkLineComponent,
  TitleComponent,
  CanvasRenderer,
]);

export interface ChartThemePalette {
  text: string;
  muted: string;
  border: string;
  splitLine: string;
  surface: string;
  tooltipBg: string;
  primary: string;
  secondary: string;
  accent: string;
  danger: string;
  success: string;
  neutral: string;
}

/** Return active chart palette based on document data-theme attribute. */
export function getChartPalette(): ChartThemePalette {
  const isDark = document.documentElement.dataset.theme === 'dark';
  if (isDark) {
    return {
      text: '#faf7f2',
      muted: '#ada1ba',
      border: '#463854',
      splitLine: '#2e2438',
      surface: '#231c2a',
      tooltipBg: '#130e19',
      primary: '#7b9bff',
      secondary: '#ed8236',
      accent: '#9c6dc7',
      danger: '#f26d5b',
      success: '#6cc070',
      neutral: '#877b96',
    };
  }
  return {
    text: '#2e2438',
    muted: '#5c4f6b',
    border: '#e2dbd0',
    splitLine: '#ede7dc',
    surface: '#faf7f2',
    tooltipBg: '#faf7f2',
    primary: '#212e5e',
    secondary: '#e45a22',
    accent: '#6f4b9b',
    danger: '#9b2c3b',
    success: '#326117',
    neutral: '#877b96',
  };
}

/** Format nanoseconds into human-readable duration strings. */
export function formatDurationNs(ns: number | null | undefined): string {
  if (ns === null || ns === undefined || !Number.isFinite(ns)) {
    return '—';
  }
  if (ns >= 1_000_000_000) {
    return `${(ns / 1_000_000_000).toFixed(2)} s`;
  }
  if (ns >= 1_000_000) {
    return `${(ns / 1_000_000).toFixed(2)} ms`;
  }
  if (ns >= 1_000) {
    return `${(ns / 1_000).toFixed(2)} us`;
  }
  return `${ns.toFixed(1)} ns`;
}

/** Format byte counts into B, KB, or MB strings. */
export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || !Number.isFinite(bytes)) {
    return '—';
  }
  if (bytes >= 1_048_576) {
    return `${(bytes / 1_048_576).toFixed(2)} MB`;
  }
  if (bytes >= 1_024) {
    return `${(bytes / 1_024).toFixed(2)} KB`;
  }
  return `${bytes.toFixed(0)} B`;
}

/** Format percentage values for axis labels and tooltips. */
export function formatPercent(pct: number | null | undefined): string {
  if (pct === null || pct === undefined || !Number.isFinite(pct)) {
    return '—';
  }
  return `${pct.toFixed(1)}%`;
}

export interface MountedChart {
  chart: EChartsType;
  refresh: () => void;
  dispose: () => void;
}

/** Mount a tree-shaken ECharts instance with ResizeObserver and theme-change synchronization. */
export function mountChart(
  container: HTMLElement,
  buildOption: (palette: ChartThemePalette) => EChartsCoreOption,
): MountedChart {
  const chart = echarts.init(container, undefined, { renderer: 'canvas' });

  const render = () => {
    const palette = getChartPalette();
    const option = buildOption(palette);
    chart.setOption(
      {
        ...option,
        textStyle: {
          fontFamily: "'Figtree', ui-sans-serif, system-ui, sans-serif",
          ...(typeof option.textStyle === 'object' && option.textStyle !== null ? option.textStyle : {}),
        },
      },
      { notMerge: true },
    );
  };

  render();

  const observer = new ResizeObserver(() => {
    chart.resize();
  });
  observer.observe(container);

  const onThemeChange = () => {
    render();
  };
  window.addEventListener('bifrost-theme-change', onThemeChange);

  return {
    chart,
    refresh: render,
    dispose: () => {
      observer.disconnect();
      window.removeEventListener('bifrost-theme-change', onThemeChange);
      chart.dispose();
    },
  };
}
