import { useEffect, useRef, useState } from 'react';
import * as d3 from 'd3';
import type { TaskInstance } from '../api/types';
import { STATE_HEX } from '../lib/format';

interface Props {
  tasks: TaskInstance[];
  topoOrder: string[];
}

export function GanttChart({ tasks, topoOrder }: Props) {
  const svgRef = useRef<SVGSVGElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const [containerWidth, setContainerWidth] = useState(0);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const ro = new ResizeObserver((entries) => {
      setContainerWidth(entries[0]?.contentRect.width ?? 0);
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  useEffect(() => {
    if (!svgRef.current || !containerRef.current) return;
    const svg = d3.select(svgRef.current);
    svg.selectAll('*').remove();

    const width = containerRef.current.clientWidth || 800;
    const rowH = 30;
    const marginLeft = 150;
    const marginRight = 24;
    const marginTop = 32;
    const marginBottom = 16;

    const visibleTasks = tasks.filter((t) => t.StartedAt || t.QueuedAt);
    if (visibleTasks.length === 0) {
      svg
        .attr('width', width)
        .attr('height', 100)
        .append('text')
        .attr('x', width / 2)
        .attr('y', 50)
        .attr('fill', '#394759')
        .attr('text-anchor', 'middle')
        .attr('font-family', 'JetBrains Mono, monospace')
        .attr('font-size', 12)
        .text('No timing data for this run');
      return;
    }

    const allTimes = visibleTasks.flatMap((t) =>
      ([t.QueuedAt, t.StartedAt, t.EndedAt].filter(Boolean) as string[])
    );
    const extentResult = d3.extent(allTimes.map((s) => new Date(s)));
    const tMin = extentResult[0];
    const tMax = extentResult[1];
    if (!tMin || !tMax) return;

    const height = marginTop + topoOrder.length * rowH + marginBottom;
    svg.attr('width', width).attr('height', height);

    // Background
    svg.append('rect').attr('width', width).attr('height', height).attr('fill', '#07090d');

    const x = d3.scaleTime().domain([tMin, tMax]).range([marginLeft, width - marginRight]);

    // Grid lines
    svg.append('g')
      .attr('transform', `translate(0,${marginTop})`)
      .call(
        d3.axisTop(x).ticks(6).tickSize(-(height - marginTop - marginBottom)).tickFormat(() => '')
      )
      .call((g) => g.select('.domain').remove())
      .call((g) => g.selectAll<SVGLineElement, unknown>('line').attr('stroke', '#1e2a3a').attr('stroke-dasharray', '2,4'));

    // X axis ticks
    svg.append('g')
      .attr('transform', `translate(0,${marginTop})`)
      .call(d3.axisTop(x).ticks(6))
      .call((g) => g.select('.domain').remove())
      .call((g) => g.selectAll<SVGTextElement, unknown>('text')
        .attr('fill', '#394759')
        .attr('font-size', 9.5)
        .attr('font-family', 'JetBrains Mono, monospace')
      );

    // Rows
    topoOrder.forEach((taskId, i) => {
      const y = marginTop + i * rowH;
      const taskTIs = tasks.filter((t) => t.TaskID === taskId);

      // Alternating row background
      if (i % 2 === 0) {
        svg.append('rect')
          .attr('x', 0).attr('y', y)
          .attr('width', width).attr('height', rowH)
          .attr('fill', 'rgba(255,255,255,0.012)');
      }

      // Task label
      svg.append('text')
        .attr('x', marginLeft - 8).attr('y', y + rowH / 2 + 4)
        .attr('text-anchor', 'end')
        .attr('fill', '#6b7f96')
        .attr('font-size', 10.5)
        .attr('font-family', 'JetBrains Mono, monospace')
        .text(taskId);

      taskTIs.forEach((ti) => {
        const color = STATE_HEX[ti.State] ?? '#2a3a4e';
        const barY = y + 5;
        const barH = rowH - 10;

        // Queue bar
        if (ti.QueuedAt && ti.StartedAt) {
          const x1 = x(new Date(ti.QueuedAt));
          const x2 = x(new Date(ti.StartedAt));
          if (x2 > x1) {
            svg.append('rect')
              .attr('x', x1).attr('y', barY)
              .attr('width', x2 - x1).attr('height', barH)
              .attr('fill', color).attr('opacity', 0.2).attr('rx', 2);
          }
        }

        // Run bar
        if (ti.StartedAt) {
          const x1 = x(new Date(ti.StartedAt));
          const x2 = ti.EndedAt ? x(new Date(ti.EndedAt)) : x(tMax);
          if (x2 > x1) {
            svg.append('rect')
              .attr('x', x1).attr('y', barY)
              .attr('width', Math.max(3, x2 - x1)).attr('height', barH)
              .attr('fill', color).attr('opacity', 0.8).attr('rx', 2)
              .append('title').text(`${taskId}: ${ti.State}`);
          }
        }
      });
    });
  }, [tasks, topoOrder, containerWidth]);

  return (
    <div ref={containerRef} style={{ width: '100%', height: '100%', overflow: 'auto', background: 'var(--color-bg-base)' }}>
      <svg ref={svgRef} />
    </div>
  );
}
