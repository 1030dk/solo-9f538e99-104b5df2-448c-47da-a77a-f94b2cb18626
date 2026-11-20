(function () {
  "use strict";

  const TERMINAL = ["completed", "cancelled", "error", "recovered", "not_recovered", "ended"];

  function text(el, value) {
    if (el) el.textContent = value;
  }

  // ---------------------------------------------------------------------
  // Prepared-plan diagnosis
  // ---------------------------------------------------------------------
  (function planPoller() {
    const panel = document.getElementById("plan-round");
    if (!panel) return;

    const planId = panel.dataset.planId;
    let stopped = TERMINAL.includes(panel.dataset.planStatus);

    function render(plan) {
      const badges = ["plan-status-badge", "plan-status-badge-2"];
      badges.forEach(function (id) {
        const badge = document.getElementById(id);
        if (badge) {
          badge.className = "status status-" + plan.status;
          badge.textContent = plan.status;
        }
      });

      const session = plan.session || {};
      const stateEl = document.getElementById("plan-session-state");
      if (stateEl) {
        stateEl.innerHTML = session.alive
          ? '<span class="tag tag-ok">存活</span> ' + (session.state || "")
          : '<span class="tag">已释放</span>';
      }
      const releaseEl = document.getElementById("plan-session-release");
      if (releaseEl && session.released_at) {
        releaseEl.innerHTML =
          '<span class="mono">' + session.released_at + "</span> · " +
          (session.release_reason || "") +
          (session.release_verified
            ? ' <span class="tag tag-ok">数据库确认已释放</span>'
            : ' <span class="tag tag-warn">尚未确认</span>');
      }

      ["generic", "custom"].forEach(function (key) {
        const path = plan[key];
        const card = document.getElementById("plan-" + key + "-card");
        const status = document.getElementById("plan-" + key + "-status");
        if (!card || !path) return;
        if (status) status.textContent = path.status;
        card.classList.toggle("card-timeout", path.status === "timeout");
        text(document.getElementById("plan-" + key + "-rows"), path.returned_rows);
        text(document.getElementById("plan-" + key + "-hit"), path.shared_hit_blocks);
        text(document.getElementById("plan-" + key + "-read"), path.shared_read_blocks);
      });
    }

    async function poll() {
      if (stopped) return;
      try {
        const res = await fetch(
          "/api/state?plan_id=" + encodeURIComponent(planId),
          { headers: { Accept: "application/json" }, cache: "no-store" }
        );
        if (!res.ok) {
          stopped = true;
          return;
        }
        const data = await res.json();
        const plan = data.plan;
        if (!plan) {
          stopped = true;
          const wrap = document.createElement("div");
          wrap.className = "banner banner-error";
          wrap.textContent =
            "该计划诊断记录已不存在（服务可能已重启），本页面不再可操作。";
          panel.prepend(wrap);
          return;
        }
        if (plan.status !== panel.dataset.planStatus) {
          // Status changes which controls are valid: reload so the page never
          // shows an action the server would reject.
          stopped = true;
          window.location.reload();
          return;
        }
        render(plan);
      } catch (err) {
        /* transient network error: keep polling */
      }
      if (!stopped) setTimeout(poll, 1500);
    }

    if (!stopped) setTimeout(poll, 1200);
  })();

  // ---------------------------------------------------------------------
  // Row-lock drill
  // ---------------------------------------------------------------------
  (function drillPoller() {
    const panel = document.getElementById("drill-panel");
    if (!panel) return;

    const drillId = panel.dataset.drillId;
    let stopped = TERMINAL.includes(panel.dataset.status);

    function setText(id, value) {
      text(document.getElementById(id), value);
    }

    function render(drill) {
      const holder = drill.holder;
      const waiter = drill.waiter;
      setText("holder-state", holder ? holder.state : "已结束");
      setText("waiter-state", waiter ? waiter.state : "已结束");

      const waitEl = document.getElementById("waiter-wait");
      if (waitEl) {
        if (waiter && waiter.wait_event_type) {
          waitEl.innerHTML =
            '<span class="tag tag-warn">' +
            waiter.wait_event_type + " / " + waiter.wait_event +
            "</span>";
        } else if (waiter) {
          waitEl.textContent = "不在等待";
        } else {
          waitEl.textContent = "—";
        }
      }

      const blockersEl = document.getElementById("waiter-blockers");
      if (blockersEl) {
        blockersEl.textContent = (drill.blockers || []).length
          ? drill.blockers.map(function (b) { return b.pid; }).join(", ")
          : "无";
      }

      const confirmedEl = document.getElementById("blocking-confirmed");
      if (confirmedEl) {
        if (drill.blocking_confirmed) {
          confirmedEl.innerHTML =
            '<span class="tag tag-ok">是（' + drill.identity.holder.pid +
            " 正在阻塞 " + drill.identity.waiter.pid + "）</span>";
        } else {
          confirmedEl.innerHTML = '<span class="tag tag-bad">未观察到</span>';
        }
      }

      const badge = document.getElementById("status-badge");
      if (badge) {
        badge.className = "status status-" + drill.status;
        badge.textContent = drill.status;
      }
    }

    async function poll() {
      if (stopped) return;
      try {
        const res = await fetch(
          "/api/state?drill_id=" + encodeURIComponent(drillId),
          { headers: { Accept: "application/json" }, cache: "no-store" }
        );
        if (!res.ok) {
          stopped = true;
          return;
        }
        const data = await res.json();
        const drill = data.drill;
        if (!drill) {
          // The server no longer knows this drill (e.g. restart).
          stopped = true;
          const wrap = document.createElement("div");
          wrap.className = "banner banner-error";
          wrap.textContent =
            "该演练记录已不存在（服务可能已重启），本页面不再可操作。";
          panel.prepend(wrap);
          return;
        }
        if (drill.status !== panel.dataset.status) {
          stopped = true;
          window.location.reload();
          return;
        }
        render(drill);
      } catch (err) {
        /* transient network error: keep polling */
      }
      if (!stopped) setTimeout(poll, 1500);
    }

    if (!stopped) setTimeout(poll, 1000);
  })();
})();
