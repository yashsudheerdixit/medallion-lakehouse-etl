let revenueChart = null;
let quarantineChart = null;
let cachedData = null;

const fmtInt = (n) => new Intl.NumberFormat("en-US").format(n);

function sumValues(obj) {
  return Object.values(obj || {}).reduce((acc, v) => acc + Number(v || 0), 0);
}

function renderZoneList(elementId, countsObj) {
  const el = document.getElementById(elementId);
  el.innerHTML = Object.entries(countsObj)
    .map(
      ([table, count]) =>
        `<li><span>${table}</span><span class="count">${fmtInt(count)}</span></li>`
    )
    .join("");
}

function renderKpis(data) {
  const bronzeTotal = sumValues(data.layer_counts.bronze);
  const silverTotal = sumValues(data.layer_counts.silver);
  const quarantineTotal = sumValues(data.layer_counts.quarantine);
  const factOrders = data.layer_counts.gold.fact_orders || 0;
  const passRate = bronzeTotal > 0 ? ((silverTotal * 100) / bronzeTotal).toFixed(2) : "0.00";

  document.getElementById("kpi-bronze").textContent = fmtInt(bronzeTotal);
  document.getElementById("kpi-silver").textContent = fmtInt(silverTotal);
  document.getElementById("kpi-pass-rate").textContent = `Overall pass rate: ${passRate}%`;
  document.getElementById("kpi-quarantine").textContent = fmtInt(quarantineTotal);
  document.getElementById("kpi-gold-orders").textContent = fmtInt(factOrders);

  const exportedDate = new Date(data.exported_at);
  document.getElementById("exported-at").textContent =
    `Snapshot: ${exportedDate.toISOString().slice(0, 19).replace("T", " ")} UTC`;
}

function renderRevenueChart(currencyFilter) {
  const rows = (cachedData?.daily_revenue || []).filter(
    (r) => currencyFilter === "ALL" || r.currency === currencyFilter
  );

  const byDate = {};
  for (const r of rows) {
    if (!byDate[r.order_date]) {
      byDate[r.order_date] = { revenue: 0, orders: 0 };
    }
    byDate[r.order_date].revenue += Number(r.gross_revenue || 0);
    byDate[r.order_date].orders += Number(r.total_orders || 0);
  }

  const dates = Object.keys(byDate).sort();
  const revenues = dates.map((d) => Number(byDate[d].revenue.toFixed(2)));
  const orders = dates.map((d) => byDate[d].orders);

  const ctx = document.getElementById("revenue-chart");
  if (revenueChart) revenueChart.destroy();

  revenueChart = new Chart(ctx, {
    type: "bar",
    data: {
      labels: dates,
      datasets: [
        {
          label: `Gross Revenue (${currencyFilter})`,
          data: revenues,
          backgroundColor: "rgba(56, 189, 248, 0.7)",
          borderColor: "#38bdf8",
          borderWidth: 1,
          borderRadius: 6,
          yAxisID: "y",
        },
        {
          label: "Orders",
          data: orders,
          type: "line",
          borderColor: "#34d399",
          backgroundColor: "#34d399",
          tension: 0.25,
          yAxisID: "y1",
        },
      ],
    },
    options: {
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { labels: { color: "#cbd5e1" } },
      },
      scales: {
        x: { ticks: { color: "#94a3b8" }, grid: { color: "rgba(148,163,184,0.1)" } },
        y: {
          position: "left",
          ticks: {
            color: "#94a3b8",
            callback: (v) => fmtInt(v),
          },
          grid: { color: "rgba(148,163,184,0.1)" },
        },
        y1: {
          position: "right",
          ticks: { color: "#34d399" },
          grid: { drawOnChartArea: false },
        },
      },
    },
  });
}

function renderQuarantineChart(breakdown) {
  const byReason = {};
  for (const row of breakdown || []) {
    byReason[row.error_reason] = (byReason[row.error_reason] || 0) + Number(row.count || 0);
  }
  const sorted = Object.entries(byReason).sort((a, b) => b[1] - a[1]);
  const labels = sorted.map(([reason]) => reason);
  const values = sorted.map(([, count]) => count);

  const ctx = document.getElementById("quarantine-chart");
  if (quarantineChart) quarantineChart.destroy();

  quarantineChart = new Chart(ctx, {
    type: "bar",
    data: {
      labels,
      datasets: [
        {
          label: "Quarantined Rows",
          data: values,
          backgroundColor: [
            "rgba(251, 113, 133, 0.78)",
            "rgba(251, 191, 36, 0.78)",
            "rgba(167, 139, 250, 0.78)",
            "rgba(56, 189, 248, 0.78)",
            "rgba(52, 211, 153, 0.78)",
          ],
          borderRadius: 6,
        },
      ],
    },
    options: {
      indexAxis: "y",
      responsive: true,
      maintainAspectRatio: false,
      plugins: {
        legend: { display: false },
      },
      scales: {
        x: { ticks: { color: "#94a3b8" }, grid: { color: "rgba(148,163,184,0.1)" } },
        y: { ticks: { color: "#e2e8f0", font: { family: "JetBrains Mono", size: 11 } }, grid: { display: false } },
      },
    },
  });
}

function renderDqTable(entityFilter) {
  const rows = (cachedData?.data_quality_summary || []).filter(
    (r) => entityFilter === "ALL" || r.entity === entityFilter
  );
  const tbody = document.getElementById("dq-table-body");
  tbody.innerHTML = rows
    .map((r) => {
      const rateClass = r.pass_rate_pct >= 92 ? "pill-good" : "pill-warn";
      return `
        <tr>
          <td><code>${r.batch_date}</code></td>
          <td>${r.entity}</td>
          <td class="num">${fmtInt(r.bronze_rows)}</td>
          <td class="num">${fmtInt(r.silver_rows)}</td>
          <td class="num">${fmtInt(r.quarantine_rows)}</td>
          <td class="num">${fmtInt(r.dedup_filtered_rows)}</td>
          <td class="num"><span class="pill ${rateClass}">${r.pass_rate_pct.toFixed(2)}%</span></td>
          <td><code>${r.top_error_reason}</code></td>
        </tr>
      `;
    })
    .join("");
}

function renderScd2Table(samples) {
  const tbody = document.getElementById("scd2-table-body");
  tbody.innerHTML = (samples || [])
    .map((r) => {
      const currentBadge = r.is_current
        ? '<span class="pill pill-good">TRUE</span>'
        : '<span class="pill pill-muted">FALSE</span>';
      const effectiveTo = r.effective_to ? r.effective_to.slice(0, 19).replace("T", " ") : "NULL (Active)";
      return `
        <tr>
          <td><code>${r.customer_id}</code></td>
          <td>${r.email}</td>
          <td>${r.country}</td>
          <td><strong>${r.segment}</strong></td>
          <td><code>${r.effective_from.slice(0, 19).replace("T", " ")}</code></td>
          <td><code>${effectiveTo}</code></td>
          <td>${currentBadge}</td>
          <td><code>${r.source_batch_date}</code></td>
        </tr>
      `;
    })
    .join("");
}

async function init() {
  try {
    const resp = await fetch("data/lakehouse_metrics.json");
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    cachedData = await resp.json();

    renderKpis(cachedData);
    renderZoneList("list-bronze", cachedData.layer_counts.bronze);
    renderZoneList("list-silver", cachedData.layer_counts.silver);
    renderZoneList("list-quarantine", cachedData.layer_counts.quarantine);
    renderZoneList("list-gold", cachedData.layer_counts.gold);

    renderRevenueChart("USD");
    renderQuarantineChart(cachedData.quarantine_breakdown);
    renderDqTable("ALL");
    renderScd2Table(cachedData.scd2_samples);

    document.getElementById("currency-filter").addEventListener("change", (e) => {
      renderRevenueChart(e.target.value);
    });
    document.getElementById("entity-filter").addEventListener("change", (e) => {
      renderDqTable(e.target.value);
    });
  } catch (err) {
    document.getElementById("exported-at").textContent = `Failed to load metrics: ${err.message}`;
  }
}

document.addEventListener("DOMContentLoaded", init);

/* Interactive micro-interactions (velocity tilt + magnetic buttons) */
(function () {
  if (typeof window === "undefined") return;
  if (window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
  document.addEventListener("pointermove", (e) => {
    const card = e.target.closest?.(".kpi-card, .card, .chart-card, .metric-card");
    if (card) {
      const r = card.getBoundingClientRect();
      const px = (e.clientX - r.left) / r.width - 0.5;
      const py = (e.clientY - r.top) / r.height - 0.5;
      card.style.transform = `perspective(800px) rotateX(${(-py * 4).toFixed(2)}deg) rotateY(${(px * 4).toFixed(2)}deg) translateY(-2px)`;
    }
    const btn = e.target.closest?.(".btn-github, .btn-primary");
    if (btn) {
      const r = btn.getBoundingClientRect();
      const dx = (e.clientX - r.left - r.width / 2) * 0.14;
      const dy = (e.clientY - r.top - r.height / 2) * 0.14;
      btn.style.transform = `translate3d(${dx.toFixed(1)}px, ${dy.toFixed(1)}px, 0)`;
    }
  });
  document.addEventListener("pointerout", (e) => {
    const card = e.target.closest?.(".kpi-card, .card, .chart-card, .metric-card");
    if (card && (!e.relatedTarget || !card.contains(e.relatedTarget))) {
      card.style.transform = "";
    }
    const btn = e.target.closest?.(".btn-github, .btn-primary");
    if (btn && (!e.relatedTarget || !btn.contains(e.relatedTarget))) {
      btn.style.transform = "";
    }
  });
})();
