import { mountChart, getChartPalette } from './echarts';
import type { Report } from './report';

type Measurement = Report['groups'][number]['engines'][number]['cells'][number]['measurements'][number];

function select(m: Measurement, stat: string) {
  if (m.median === null) return null;
  if (stat === 'median') return m.median;
  const rounds = m.rounds as number[];
  if (stat === 'min') return Math.min(...rounds);
  if (stat === 'max') return Math.max(...rounds);
  return rounds[Number(stat) - 1];
}

export function explore(section: HTMLElement) {
  const report = JSON.parse(section.querySelector('script')!.textContent!) as Report;
  const { sizes, paced } = report;
  const control = (name: string) => section.querySelector<HTMLSelectElement>('[data-' + name + ']')!;
  const metric = control('metric'),
    size = control('size'),
    stat = control('stat');
  const log = section.querySelector<HTMLInputElement>('[data-log]')!;
  const plot = section.querySelector<HTMLElement>('.plot')!;
  const table = section.querySelector('tbody')!;
  const loads = sizes.map((n) => n.toLocaleString('en-US'));
  const narrow = window.matchMedia('(max-width: 660px)');

  const mounted = mountChart(plot, (palette) => {
    const { engines } = report.groups[Number(control('group')?.value ?? 0)];
    const index = Number(metric.value);
    const current = report.metrics[index];
    const load = Number(size.value);
    const all = load === -1;

    const format = (value: number | null) =>
      value === null ? '—' : value.toLocaleString('en-US', { maximumFractionDigits: current.digits });
    const selected = (cell: (typeof engines)[number]['cells'][number]) =>
      select(cell.measurements[index], stat.value);

    const heading = [
      stat.selectedOptions[0].text,
      current.unit,
      current.higher ? 'higher is better' : 'lower is better',
    ];
    const warnings = new Set<string>();
    const visible = engines.filter((engine) => {
      if (engine.cells.some((cell) => selected(cell) !== null)) return true;
      warnings.add(engine.name + ' did not report this metric.');
      return false;
    });
    const addRows = (engine: (typeof engines)[number]) => {
      engine.cells.forEach((cell, i) => {
        if (!all && i !== load) return;
        const m = cell.measurements[index];
        const tr = table.insertRow();
        const count = cell.saturated.filter(Boolean).length;
        if (count)
          warnings.add(
            engine.name +
              ' saturated in ' +
              count +
              ' of 5 rounds at ' +
              loads[i] +
              ' jobs/s. Its latency includes queue growth.',
          );
        const entries = [
          engine.name,
          loads[i],
          format(m.median),
          ...m.rounds.map((r, j) => format(r) + (cell.saturated[j] ? ' (saturated)' : '')),
        ];
        for (const text of entries) tr.insertCell().textContent = text;
      });
    };
    table.replaceChildren();
    engines.forEach(addRows);
    const color = (i: number) => {
      const name = visible[i].name;
      if (name.startsWith('DBOS')) return palette.success;
      if (name.startsWith('Restate')) return name.endsWith('Go') ? palette.accent : palette.primary;
      if (name === 'Bifrost.Server') return palette.secondary;
      if (name.endsWith('KeyedRelaxed')) return palette.neutral;
      if (name.endsWith('Relaxed')) return palette.text === '#faf7f2' ? '#58c8d6' : '#167883';
      return palette.danger;
    };
    const label = (i: number) => visible[i].name;
    const units = paced ? ' jobs/s' : ' ' + report.id;
    const hint = all
      ? 'Select an engine in the legend to hide or restore its line.'
      : 'Dots show the five individual rounds. Overlapping dots indicate similar results.';
    const zero = visible.some((e) =>
      e.cells.some((c, i) => (all || i === load) && c.measurements[index].rounds.includes(0)),
    );
    log.disabled = zero;
    if (zero && log.checked) {
      log.checked = false;
    }
    if (log.checked) heading.push('log scale');
    section.querySelector('.caption')!.textContent = heading.join('  ·  ');
    if (zero) warnings.add('Zero values require a linear scale.');
    section.querySelector('.note')!.textContent = [hint, ...warnings].join(' ');
    const compact = narrow.matches;
    const valueAxis = {
      type: log.checked ? 'log' : 'value',
      axisLabel: {
        color: palette.muted,
        hideOverlap: true,
        formatter: (n: number) => n.toLocaleString('en-US', { maximumSignificantDigits: 4 }),
      },
      splitLine: { lineStyle: { color: palette.border, type: 'dashed' } },
      splitNumber: compact ? 4 : 6,
    };
    const tooltip = {
      trigger: 'axis',
      confine: true,
      renderMode: 'richText',
      backgroundColor: palette.tooltipBg,
      borderColor: palette.border,
      textStyle: { color: palette.text, fontSize: compact ? 11 : 13 },
    };
    if (all) {
      return {
        animationDuration: 220,
        color: visible.map((_, i) => color(i)),
        legend: {
          bottom: 0,
          type: compact ? 'plain' : 'scroll',
          textStyle: { color: palette.text, fontSize: compact ? 11 : 13 },
          itemGap: compact ? 8 : 16,
          itemWidth: compact ? 14 : 24,
        },
        grid: {
          top: 20,
          left: compact ? 52 : 76,
          right: compact ? 30 : 55,
          bottom: compact ? 126 : 75,
        },
        tooltip: { ...tooltip, valueFormatter: (n: number) => format(n) + ' ' + current.unit },
        xAxis: {
          type: 'category',
          data: loads,
          boundaryGap: false,
          axisLine: { lineStyle: { color: palette.border } },
          axisLabel: {
            color: palette.muted,
            interval: 0,
            formatter: (v: string) => (compact ? v : v + units),
          },
        },
        yAxis: valueAxis,
        series: visible.map((engine) => ({
          name: engine.name,
          type: 'line',
          symbolSize: 9,
          lineStyle: { width: 3 },
          emphasis: { focus: 'series' },
          data: engine.cells.map((c) => selected(c)),
        })),
      };
    }
    const bars = visible.map((e, i) => ({
      value: selected(e.cells[load]),
      itemStyle: { color: color(i), borderRadius: [0, 4, 4, 0] },
    }));
    const dots = visible.flatMap((e, i) => e.cells[load].measurements[index].rounds.map((n) => [n, i]));
    return {
      animationDuration: 220,
      grid: { left: compact ? 8 : 166, right: compact ? 16 : 82, top: compact ? 22 : 8, bottom: 32 },
      tooltip: {
        ...tooltip,
        formatter: (params: { dataIndex: number }[]) => {
          const i = params[0].dataIndex;
          const m = visible[i].cells[load].measurements[index];
          return [
            label(i) + ' · ' + loads[load] + units,
            'Median   ' + format(m.median) + ' ' + current.unit,
            ...m.rounds.map(
              (r, j) =>
                'Round ' +
                (j + 1) +
                '    ' +
                format(r) +
                (visible[i].cells[load].saturated[j] ? '  saturated' : ''),
            ),
          ].join('\n');
        },
      },
      xAxis: valueAxis,
      yAxis: [
        {
          type: 'category',
          inverse: true,
          data: visible.map((e) => e.name),
          axisTick: { show: false },
          axisLine: { show: false },
          axisLabel: { show: !compact, color: palette.text, fontWeight: 600, fontSize: 13 },
        },
        {
          type: 'category',
          inverse: true,
          data: bars.map((b) => format(b.value)),
          position: 'right',
          axisLine: { show: false },
          axisTick: { show: false },
          axisLabel: { show: !compact, color: palette.text, fontWeight: 700, fontSize: 13 },
        },
      ],
      series: [
        {
          type: 'bar',
          data: bars,
          barWidth: compact ? 14 : 24,
          label: {
            show: compact,
            position: [0, -17],
            color: palette.text,
            fontWeight: 600,
            formatter: (p: { value: number; dataIndex: number }) =>
              label(p.dataIndex) + '   ' + format(p.value),
          },
        },
        {
          type: 'scatter',
          data: dots,
          symbolSize: 8,
          silent: true,
          tooltip: { show: false },
          itemStyle: {
            color: palette.surface,
            borderColor: palette.text,
            borderWidth: 1.5,
            opacity: 0.92,
          },
        },
      ],
    };
  });
  section.querySelector('.filters')!.addEventListener('change', mounted.refresh);
  narrow.addEventListener('change', mounted.refresh);
  section.querySelector('[data-export]')!.addEventListener('click', () => {
    const link = document.createElement('a');
    link.download =
      [
        report.id,
        control('group')?.selectedOptions[0].text ?? 'all',
        report.metrics[Number(metric.value)].field,
        size.selectedOptions[0].text,
        stat.value,
      ].join('-') + '.png';
    const palette = getChartPalette();
    const chart = mounted.chart.renderToCanvas({ pixelRatio: 2, backgroundColor: palette.surface });
    const image = document.createElement('canvas');
    image.width = chart.width + 64;
    image.height = chart.height + 178;
    const ctx = image.getContext('2d')!;
    ctx.fillStyle = palette.surface;
    ctx.fillRect(0, 0, image.width, image.height);
    ctx.fillStyle = palette.text;
    ctx.font = 'bold 34px Figtree, sans-serif';
    const group = control('group')?.selectedOptions[0].text;
    const title = [report.title, group, metric.selectedOptions[0].text].filter(Boolean).join(' · ');
    ctx.fillText(title, 32, 52, chart.width);
    ctx.font = '25px Figtree, sans-serif';
    const batch =
      size.value === '-1'
        ? size.selectedOptions[0].text
        : size.selectedOptions[0].text + (paced ? ' jobs/s' : ' ' + report.id);
    ctx.fillText(batch + ' · ' + section.querySelector('.caption')!.textContent, 32, 94, chart.width);
    ctx.drawImage(chart, 32, 110);
    ctx.fillText(
      'bifrost.lvlup.software  /  15 December 2026  /  Five randomized rounds',
      32,
      image.height - 20,
      chart.width,
    );
    link.href = image.toDataURL();
    link.click();
  });
}
