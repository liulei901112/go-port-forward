/**
 * stats.js — 统计概览页 D3 图表 | Statistics overview charts (D3 v7)
 * 依赖 Dependencies: /js/lib/d3.min.js (bundled, offline)
 */
'use strict'

;(function () {
  const last = { data: null }

  const cssVar = (name, fallback) => {
    const value = getComputedStyle(document.documentElement).getPropertyValue(name).trim()
    return value || fallback
  }

  const colors = () => ({
    primary: cssVar('--color-primary', '#154979'),
    success: cssVar('--color-success', '#2E7D32'),
    info: cssVar('--color-info', '#1565C0'),
    warning: cssVar('--color-warning', '#E65100'),
    danger: cssVar('--color-danger', '#C62828'),
    text: cssVar('--color-text-secondary', '#666666'),
    grid: cssVar('--color-border', '#D9D9D9')
  })

  const fmtBytes = (n) => {
    n = Number(n) || 0
    if (!n) return '0 B'
    const units = ['B', 'KB', 'MB', 'GB', 'TB', 'PB']
    let i = 0
    while (n >= 1024 && i < units.length - 1) { n /= 1024; i++ }
    return n.toFixed(n >= 10 || i === 0 ? 0 : 1) + ' ' + units[i]
  }

  const fmtNumber = (n) => Number(n || 0).toLocaleString()

  function downsample(rows, maxPoints, fields, mode) {
    if (!rows || rows.length <= maxPoints) return rows || []
    const step = rows.length / maxPoints
    const out = []
    for (let i = 0; i < maxPoints; i++) {
      const slice = rows.slice(Math.floor(i * step), Math.floor((i + 1) * step))
      if (!slice.length) continue
      const row = { time: slice[slice.length - 1].time }
      fields.forEach((key) => {
        const values = slice.map((r) => Number(r[key]) || 0)
        row[key] = mode === 'last' ? values[values.length - 1] : values.reduce((a, b) => a + b, 0) / values.length
      })
      out.push(row)
    }
    return out
  }

  function tooltip() {
    let el = document.getElementById('stats-chart-tooltip')
    if (!el) {
      el = document.createElement('div')
      el.id = 'stats-chart-tooltip'
      el.className = 'chart-tooltip'
      document.body.appendChild(el)
    }
    return d3.select(el)
  }

  function drawSeries(id, data, definitions, options) {
    const node = document.getElementById(id)
    if (!node || typeof d3 === 'undefined') return
    const svg = d3.select(node)
    svg.selectAll('*').remove()

    const width = Math.max(320, node.clientWidth || 640)
    const height = Math.max(180, node.clientHeight || 240)
    const margin = { top: 16, right: 16, bottom: 30, left: 62 }
    svg.attr('viewBox', `0 0 ${width} ${height}`)

    const rows = (data.series || []).map((r) => ({ time: r.time, ...r }))
    const c = colors()
    if (!rows.length) {
      svg.append('text')
        .attr('x', width / 2).attr('y', height / 2)
        .attr('text-anchor', 'middle').attr('fill', c.text)
        .style('font-size', '13px')
        .text('暂无统计数据 | No data yet')
      return
    }

    const x = d3.scaleTime()
      .domain([new Date(data.from), new Date(data.to)])
      .range([margin.left, width - margin.right])
    const fields = definitions.map((d) => d.key)
    const rawMax = d3.max(rows, (r) => d3.max(fields, (key) => Number(r[key]) || 0)) || 0
    if (rawMax === 0) {
      svg.append('text')
        .attr('x', width / 2).attr('y', height / 2)
        .attr('text-anchor', 'middle').attr('fill', c.text)
        .style('font-size', '13px')
        .text('暂无统计数据 | No data yet')
      return
    }
    const maxValue = rawMax
    const y = d3.scaleLinear().domain([0, maxValue * 1.1]).nice()
      .range([height - margin.bottom, margin.top])

    svg.append('g')
      .attr('class', 'chart-grid')
      .attr('transform', `translate(${margin.left},0)`)
      .call(d3.axisLeft(y).ticks(4).tickSize(-(width - margin.left - margin.right)).tickFormat(''))
    svg.append('g')
      .attr('class', 'chart-axis')
      .attr('transform', `translate(0,${height - margin.bottom})`)
      .call(d3.axisBottom(x).ticks(6).tickFormat(timeFormat(data.range)))
    svg.append('g')
      .attr('class', 'chart-axis')
      .attr('transform', `translate(${margin.left},0)`)
      .call(d3.axisLeft(y).ticks(4).tickFormat(options && options.percent ? (v) => v : fmtBytes))

    definitions.forEach((def) => {
      if (def.area) {
        svg.append('path').datum(rows)
          .attr('fill', def.color).attr('opacity', 0.12)
          .attr('d', d3.area()
            .x((d) => x(new Date(d.time)))
            .y0(height - margin.bottom)
            .y1((d) => y(Number(d[def.key]) || 0))
            .curve(d3.curveMonotoneX))
      }
      svg.append('path').datum(rows)
        .attr('fill', 'none').attr('stroke', def.color).attr('stroke-width', 1.8)
        .attr('d', d3.line()
          .x((d) => x(new Date(d.time)))
          .y((d) => y(Number(d[def.key]) || 0))
          .curve(d3.curveMonotoneX))
    })

    const tip = tooltip()
    const focus = svg.append('g').style('display', 'none')
    const focusLine = focus.append('line')
      .attr('y1', margin.top).attr('y2', height - margin.bottom)
      .attr('stroke', c.grid).attr('stroke-dasharray', '3 3')
    const bisect = d3.bisector((d) => new Date(d.time)).left

    svg.append('rect')
      .attr('x', margin.left).attr('y', margin.top)
      .attr('width', Math.max(1, width - margin.left - margin.right))
      .attr('height', Math.max(1, height - margin.top - margin.bottom))
      .attr('fill', 'transparent')
      .on('mouseenter', () => { focus.style('display', null); tip.style('display', 'block') })
      .on('mouseleave', () => { focus.style('display', 'none'); tip.style('display', 'none') })
      .on('mousemove', function (event) {
        const [px] = d3.pointer(event, this)
        const target = x.invert(px)
        const i = Math.min(rows.length - 1, Math.max(0, bisect(rows, target)))
        const row = rows[i]
        focusLine.attr('x1', x(new Date(row.time))).attr('x2', x(new Date(row.time)))
        const html = `<div class="chart-tooltip__title">${new Date(row.time).toLocaleString()}</div>` +
          definitions.map((def) => {
            const value = options && options.percent ? fmtNumber(row[def.key]) : fmtBytes(row[def.key])
            return `<div class="chart-tooltip__row"><i style="background:${def.color}"></i>${def.label}<b>${value}</b></div>`
          }).join('')
        tip.html(html)
          .style('left', Math.min(window.innerWidth - 190, event.clientX + 14) + 'px')
          .style('top', Math.max(8, event.clientY - 20) + 'px')
      })
  }

  function timeFormat(range) {
    if (range === '1y') return d3.timeFormat('%Y-%m')
    if (range === '90d' || range === '30d') return d3.timeFormat('%m-%d')
    if (range === '15m' || range === '1h') return d3.timeFormat('%H:%M')
    return d3.timeFormat('%m-%d %H:%M')
  }

  function drawRanking(id, rules) {
    const node = document.getElementById(id)
    if (!node || typeof d3 === 'undefined') return
    const svg = d3.select(node)
    svg.selectAll('*').remove()
    const width = Math.max(320, node.clientWidth || 640)
    const height = Math.max(180, node.clientHeight || 240)
    svg.attr('viewBox', `0 0 ${width} ${height}`)
    const c = colors()
    const list = (rules || []).slice(0, 8)
    if (!list.length) {
      svg.append('text').attr('x', width / 2).attr('y', height / 2)
        .attr('text-anchor', 'middle').attr('fill', c.text).style('font-size', '13px')
        .text('暂无统计数据 | No data yet')
      return
    }
    const margin = { top: 8, right: 56, bottom: 8, left: 110 }
    const y = d3.scaleBand().domain(list.map((r) => r.id || r.name))
      .range([margin.top, height - margin.bottom]).padding(0.28)
    const x = d3.scaleLinear().domain([0, d3.max(list, (r) => Number(r.total_bytes) || 0) || 1])
      .range([margin.left, width - margin.right]).nice()

    svg.append('g').attr('class', 'chart-axis')
      .attr('transform', `translate(0,${height - margin.bottom})`)
      .call(d3.axisBottom(x).ticks(4).tickFormat(fmtBytes))
    svg.append('g').attr('class', 'chart-axis')
      .attr('transform', `translate(${margin.left},0)`)
      .call(d3.axisLeft(y).tickSize(0).tickFormat((id, i) => (list[i] && list[i].name) || id))

    svg.append('g').selectAll('rect').data(list).join('rect')
      .attr('x', margin.left).attr('y', (r) => y(r.id || r.name))
      .attr('height', y.bandwidth()).attr('rx', 3)
      .attr('fill', c.primary).attr('opacity', 0.78)
      .attr('width', (r) => Math.max(0, x(Number(r.total_bytes) || 0) - margin.left))
    svg.append('g').selectAll('text').data(list).join('text')
      .attr('x', (r) => Math.min(width - margin.right + 4, x(Number(r.total_bytes) || 0) + 6))
      .attr('y', (r) => y(r.id || r.name) + y.bandwidth() / 2)
      .attr('dy', '0.35em').attr('fill', c.text).style('font-size', '11px')
      .text((r) => fmtBytes(r.total_bytes))
  }

  function render(data) {
    if (!data) return
    last.data = data
    const c = colors()
    const trafficRows = downsample(data.series || [], 500, ['bytes_in', 'bytes_out'], 'sum')
    drawSeries('chart-traffic', { ...data, series: trafficRows }, [
      { key: 'bytes_in', label: '上行 | In', color: c.info, area: true },
      { key: 'bytes_out', label: '下行 | Out', color: c.success, area: true }
    ])

    const connRows = downsample(data.series || [], 500, ['active_conns', 'conns'], 'sum')
    drawSeries('chart-connections', { ...data, series: connRows }, [
      { key: 'active_conns', label: '活跃连接 | Active', color: c.primary, area: true },
      { key: 'conns', label: '新建连接 | New', color: c.warning }
    ], { percent: true })

    let acc = 0
    const cumulativeRows = (data.series || []).map((row) => {
      acc += Number(row.bytes_in) + Number(row.bytes_out)
      return { time: row.time, total: acc }
    })
    drawSeries('chart-cumulative', { ...data, series: downsample(cumulativeRows, 500, ['total'], 'last') }, [
      { key: 'total', label: '区间累计 | Cumulative', color: c.primary, area: true }
    ])

    drawRanking('chart-ranking', data.rules)
  }

  window.StatsCharts = { render, fmtBytes, fmtNumber }

  if (typeof MutationObserver !== 'undefined') {
    document.addEventListener('DOMContentLoaded', () => {
      new MutationObserver((mutations) => {
        if (mutations.some((m) => m.attributeName === 'data-bs-theme') && last.data) {
          render(last.data)
        }
      }).observe(document.documentElement, { attributes: true, attributeFilter: ['data-bs-theme'] })
    })
  }
})()
