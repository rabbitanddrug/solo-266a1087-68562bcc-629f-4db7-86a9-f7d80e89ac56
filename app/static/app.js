/* 单线计件页前端：所有写操作都走 JSON API；字节数直接展示服务端返回的实际写入值。 */
(function () {
  "use strict";

  const $ = (sel, root) => (root || document).querySelector(sel);

  function fmtBytes(n) {
    if (n === null || n === undefined || Number.isNaN(n)) return "—";
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(2) + " KiB";
    return (n / (1024 * 1024)).toFixed(2) + " MiB";
  }
  function fmtInt(n) {
    if (n === null || n === undefined) return "—";
    return Number(n).toLocaleString("zh-CN");
  }
  function fmtTime(iso) {
    if (!iso) return "—";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return iso;
    return d.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function toast(message, kind) {
    const host = $("#toast-host");
    const node = document.createElement("div");
    node.className = "toast toast-" + (kind || "ok");
    node.textContent = message;
    host.appendChild(node);
    setTimeout(() => { node.style.opacity = "0"; node.style.transition = "opacity .3s"; }, 4200);
    setTimeout(() => node.remove(), 4600);
  }

  async function api(path, options) {
    const opts = Object.assign({ headers: {} }, options || {});
    if (opts.body && typeof opts.body !== "string") {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(opts.body);
    }
    const resp = await fetch(path, opts);
    let data = null;
    try { data = await resp.json(); } catch (e) { /* 非 JSON */ }
    if (!resp.ok || (data && data.ok === false)) {
      const msg = (data && data.error && data.error.message) || ("请求失败 HTTP " + resp.status);
      const err = new Error(msg);
      err.data = data;
      err.status = resp.status;
      throw err;
    }
    return data;
  }

  function setResult(box, kind, htmlNodes) {
    box.className = "form-result " + (kind === "ok" ? "result-ok" : kind === "warn" ? "result-warn" : "result-err");
    box.textContent = "";
    if (typeof htmlNodes === "string") box.textContent = htmlNodes;
    else if (Array.isArray(htmlNodes)) htmlNodes.forEach((n) => box.appendChild(n));
    else if (htmlNodes) box.appendChild(htmlNodes);
  }

  function badge(status) {
    const b = document.createElement("span");
    let cls = "badge badge-history";
    if (status === "当前班") cls = "badge badge-current";
    else if (String(status).indexOf("已并入") === 0) cls = "badge badge-merged";
    b.className = cls;
    b.textContent = status;
    return b;
  }

  // --------------------------------------------------------------- 渲染
  function renderHealth(stats) {
    const health = stats.health || {};
    const banner = $("#write-banner");
    const pill = $("#health-pill");
    const reason = health.blocked_reason || "";
    if (health.writable === false) {
      banner.hidden = false;
      $("#write-banner-reason").textContent = reason;
      pill.className = "pill pill-warn";
      pill.textContent = "写入已暂停（可查询）";
    } else if (health.blocked_reason) {
      banner.hidden = false;
      $("#write-banner-reason").textContent = health.blocked_reason;
      pill.className = "pill pill-warn";
      pill.textContent = "写入受限";
    } else {
      banner.hidden = true;
      pill.className = "pill pill-ok";
      pill.textContent = "服务正常 · 已连接";
    }
    if (health.repair_count) {
      const sub = $("#recovery-detail");
      sub.textContent += " · 同进程修复 " + health.repair_count + " 次";
    }
  }

  function renderStats(stats) {
    $("#active-no").textContent = stats.active || "（尚未开班）";
    $("#wal-path").textContent = "WAL：" + stats.wal_path;
    $("#pid-line").textContent = "pid " + stats.pid;

    renderHealth(stats);

    const rec = stats.recovery || {};
    $("#recovery-read-bytes").textContent = fmtBytes(rec.read_bytes);
    $("#recovery-detail").textContent =
      "读到 " + fmtInt(rec.read_bytes) + " 字节 · 有效帧 " + (rec.valid_frames || 0) +
      " 条 · 提交边界 " + fmtBytes(rec.committed_bytes) +
      (rec.tail_truncated_bytes ? " · 截断未确认尾部 " + fmtBytes(rec.tail_truncated_bytes) : " · 无未确认尾部");

    $("#last-write-bytes").textContent = fmtBytes(stats.write && stats.write.last_bytes);
    $("#last-write-detail").textContent = stats.write && stats.write.last_bytes
      ? "最近一帧实际写入 " + fmtInt(stats.write.last_bytes) + " 字节，已 fsync 并提交确认"
      : "本进程尚无确认写入";
    $("#total-write-bytes").textContent = fmtBytes(stats.write && stats.write.process_total_bytes);
    $("#wal-size").textContent = "WAL 文件当前大小 " + fmtBytes(stats.wal_size_bytes) +
      (stats.wal_uncommitted_bytes ? "（未确认 " + fmtBytes(stats.wal_uncommitted_bytes) + "）" : "");

    $("#counts").textContent = stats.shift_count + " / " + stats.boundary_count + " / " + stats.merge_count;
    $("#seq-detail").textContent = "WAL 已确认序号 " + stats.seq + " · 启动于 " + fmtTime(stats.started_at);

    if (stats.fault_injection) $("#fault-card").hidden = false;

    // 写入流水
    const tbody = $("#write-table tbody");
    const recent = (stats.write && stats.write.recent) || [];
    if (!recent.length) {
      tbody.innerHTML = '<tr><td colspan="5" class="empty">暂无写入</td></tr>';
    } else {
      tbody.textContent = "";
      recent.slice(0, 30).forEach((w) => {
        const tr = document.createElement("tr");
        const label = (w.ok === false ? "失败未确认：" : "") + (w.label || "");
        [String(w.seq), w.type, label, fmtInt(w.bytes), fmtTime(w.ts)].forEach((txt, i) => {
          const td = document.createElement("td");
          td.textContent = txt;
          if (i === 3) td.className = "num";
          if (w.ok === false) { td.style.color = "var(--danger)"; }
          tr.appendChild(td);
        });
        tbody.appendChild(tr);
      });
    }
  }

  function renderShifts(shifts) {
    const tbody = $("#shifts-table tbody");
    if (!shifts.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty">还没有班单，请先开首班</td></tr>';
      return;
    }
    tbody.textContent = "";
    shifts.forEach((s) => {
      const tr = document.createElement("tr");

      const tdNo = document.createElement("td");
      const link = document.createElement("button");
      link.className = "link";
      link.textContent = s.shift_no;
      link.addEventListener("click", () => {
        $("#form-query").elements.shift_no.value = s.shift_no;
        doQuery(s.shift_no);
        window.scrollTo({ top: $("#form-query").getBoundingClientRect().top - 80, behavior: "smooth" });
      });
      tdNo.appendChild(link);
      tr.appendChild(tdNo);

      const tdStatus = document.createElement("td");
      tdStatus.appendChild(badge(s.status));
      tr.appendChild(tdStatus);

      tr.appendChild(mkCell(s.prev_shift_no || "—"));
      tr.appendChild(mkCell(s.next_shift_no || "—"));

      const tdOwn = mkCell(fmtInt(s.own_output), true);
      tr.appendChild(tdOwn);
      const tdEff = mkCell(fmtInt(s.output), true);
      tdEff.style.color = s.merge ? "var(--warn)" : "var(--ok)";
      tdEff.style.fontWeight = "700";
      tr.appendChild(tdEff);

      const tdMerge = document.createElement("td");
      if (s.merge) {
        const span = document.createElement("span");
        span.className = "tag-merge";
        span.textContent = "已合并 " + s.merge.front_shift_no + "+" + s.merge.back_shift_no +
          "（" + fmtInt(s.merge.merged_output) + "）";
        tdMerge.appendChild(span);
      } else {
        tdMerge.textContent = "—";
        tdMerge.style.color = "var(--muted)";
      }
      tr.appendChild(tdMerge);

      tr.appendChild(mkCell(String(s.piece_entries)));
      const tdQ = document.createElement("td");
      const qb = document.createElement("button");
      qb.className = "btn btn-secondary";
      qb.style.padding = "3px 10px";
      qb.style.fontSize = "12px";
      qb.textContent = "查询";
      qb.addEventListener("click", () => doQuery(s.shift_no));
      tdQ.appendChild(qb);
      tr.appendChild(tdQ);

      tbody.appendChild(tr);
    });
  }

  function mkCell(text, num) {
    const td = document.createElement("td");
    td.textContent = text;
    if (num) td.className = "num";
    return td;
  }

  function renderMerges(merges) {
    const tbody = $("#merges-table tbody");
    if (!merges.length) {
      tbody.innerHTML = '<tr><td colspan="9" class="empty">暂无撤销合并</td></tr>';
      return;
    }
    tbody.textContent = "";
    merges.slice().reverse().forEach((m) => {
      const tr = document.createElement("tr");
      [m.merge_id, m.boundary_id, m.front_shift_no, m.back_shift_no,
       fmtInt(m.front_output), fmtInt(m.back_output), fmtInt(m.merged_output),
       String(m.seq), fmtTime(m.at)].forEach((txt, i) => {
        const td = document.createElement("td");
        td.textContent = txt;
        if (i >= 4 && i <= 6) td.className = "num";
        if (i === 6) { td.style.color = "var(--warn)"; td.style.fontWeight = "700"; }
        tr.appendChild(td);
      });
      tbody.appendChild(tr);
    });
  }

  function renderQuery(shift) {
    const box = $("#query-result");
    box.textContent = "";

    const head = document.createElement("div");
    head.className = "q-head";
    const no = document.createElement("span");
    no.className = "q-no";
    no.textContent = shift["班号"] + (shift.merged_alias ? "（原班单号）" : "");
    head.appendChild(no);
    head.appendChild(badge(shift["状态"]));
    if (shift.merged_alias) {
      const tip = document.createElement("span");
      tip.className = "muted";
      tip.textContent = "该单已并入有效班 " + shift.canonical_shift_no;
      head.appendChild(tip);
    }
    box.appendChild(head);

    const grid = document.createElement("div");
    grid.className = "q-grid";
    const items = [
      ["前班号（分界来源）", shift["前班号"] || "—（首班）"],
      ["后班号（分界去向）", shift["后班号"] || "—"],
      ["本班直接产量", fmtInt(shift["本班直接产量"])],
      ["合并后产量", fmtInt(shift["合并后产量"]), true],
      ["计件笔数", String(shift.piece_entries)],
      ["开单时间(UTC)", shift.opened_at ? new Date(shift.opened_at).toLocaleString("zh-CN", { hour12: false }) : "—"],
    ];
    items.forEach(([k, v, good]) => {
      const item = document.createElement("div");
      item.className = "q-item";
      const kk = document.createElement("div");
      kk.className = "k";
      kk.textContent = k;
      const vv = document.createElement("div");
      vv.className = "v" + (good ? " good" : "");
      vv.textContent = v;
      item.appendChild(kk);
      item.appendChild(vv);
      grid.appendChild(item);
    });
    box.appendChild(grid);

    if (shift.merge) {
      const mg = document.createElement("div");
      mg.className = "q-merge";
      const title = document.createElement("div");
      title.className = "muted";
      title.textContent = "撤销合并记录 " + shift.merge.merge_id + " · 分界 " + shift.merge.boundary_id +
        " · WAL 序号 " + shift.merge.seq;
      mg.appendChild(title);
      const chips = document.createElement("div");
      chips.style.marginTop = "6px";
      shift.merged_members.forEach((mem) => {
        const chip = document.createElement("span");
        chip.className = "member-chip";
        chip.textContent = mem.shift_no + " 直接 " + fmtInt(mem.own_output) + " 件";
        chips.appendChild(chip);
      });
      const sum = document.createElement("span");
      const chip = document.createElement("span");
      chip.className = "member-chip";
      chip.style.borderColor = "rgba(251,191,36,.5)";
      chip.style.color = "var(--warn)";
      chip.textContent = "合计 " + fmtInt(shift.merge.merged_output) + " 件";
      chips.appendChild(chip);
      mg.appendChild(chips);
      box.appendChild(mg);
    }
  }

  async function doQuery(no) {
    const box = $("#query-result");
    box.className = "query-result";
    box.innerHTML = '<div class="empty">查询中…</div>';
    try {
      const data = await api("/api/shifts/" + encodeURIComponent(no));
      renderQuery(data.shift);
    } catch (e) {
      box.className = "query-result";
      box.textContent = "";
      const err = document.createElement("div");
      err.className = "result-err";
      err.textContent = "查询失败：" + e.message;
      box.appendChild(err);
    }
  }

  // --------------------------------------------------------------- 刷新
  async function refresh() {
    try {
      const [stats, shiftsData, mergesData] = await Promise.all([
        api("/api/stats"), api("/api/shifts"), api("/api/merges"),
      ]);
      renderStats(stats);
      renderShifts(shiftsData.shifts);
      renderMerges(mergesData.merges);
    } catch (e) {
      const pill = $("#health-pill");
      pill.className = "pill pill-bad";
      pill.textContent = "连接中断（服务可能正在重启）";
    }
  }

  // --------------------------------------------------------------- 表单
  function bindForm(id, buildBody, onOk, boxId) {
    const form = $(id);
    form.addEventListener("submit", async (ev) => {
      ev.preventDefault();
      const btn = form.querySelector("button[type=submit]");
      const old = btn.textContent;
      btn.disabled = true;
      try {
        const body = buildBody(new FormData(form));
        const path = form.dataset.api;
        const data = await api(path, { method: "POST", body });
        await onOk(data, form);
      } catch (e) {
        if (boxId) setResult($(boxId), "err", "操作失败：" + e.message);
        toast(e.message, "err");
        if (e.status === 503) await refresh();  // 同步顶部横幅里的拒写原因
      } finally {
        btn.disabled = false;
        btn.textContent = old;
      }
    });
  }

  bindForm("#form-open", (fd) => ({ shift_no: fd.get("shift_no") }),
    async (data, form) => {
      form.reset();
      toast("首班 " + data.shift_no + " 已落盘确认，写入 " + data.wal_bytes + " 字节", "ok");
      await refresh();
    });
  // open 的结果放到独立提示：复用 toast + 顶部刷新即可

  bindForm("#form-change", (fd) => ({ new_shift_no: fd.get("new_shift_no") }),
    async (data, form) => {
      form.reset();
      toast("换班已确认：" + data.from_shift + " → " + data.to_shift +
        "，WAL 写入 " + data.wal_bytes + " 字节（fsync）", "ok");
      await refresh();
    });

  bindForm("#form-report", (fd) => ({ qty: Number(fd.get("qty")), ref: fd.get("ref") || null }),
    async (data, form) => {
      form.reset();
      const box = $("#report-result");
      const wrap = document.createElement("div");
      const line1 = document.createElement("div");
      line1.textContent = "已确认计入班号 " + data.shift_no + "，本次 +" + data.qty +
        " 件；该班直接产量累计 " + data.shift_own_output + " 件。";
      const line2 = document.createElement("div");
      line2.innerHTML = "";
      const bytes = document.createElement("span");
      bytes.className = "big-bytes";
      bytes.textContent = "本次写入数据卷实际 " + data.wal_bytes + " 字节（帧 " +
        (data.write && data.write.frame_bytes) + " B，含 CRC，已 fsync）";
      line2.appendChild(bytes);
      wrap.appendChild(line1);
      wrap.appendChild(line2);
      setResult(box, "ok", wrap);
      toast("报件 " + data.qty + " 件已落盘：归班 " + data.shift_no + "，写入 " + data.wal_bytes + " B", "ok");
      await refresh();
    });

  bindForm("#form-undo", (fd) => ({ shift_no: fd.get("shift_no") }),
    async (data, form) => {
      const box = $("#undo-result");
      const targetNo = form.elements.shift_no.value.trim();
      if (data.idempotent) {
        form.reset();
        const m = data.merge;
        setResult(box, "warn",
          "重复撤销：该分界已合并（" + m.front_shift_no + " + " + m.back_shift_no +
          " = " + m.merged_output + " 件）。本次未写 WAL（0 字节）、未重复加数。");
        toast("重复撤销已幂等返回，未重复加数", "warn");
      } else {
        form.reset();
        const m = data.merge;
        const wrap = document.createElement("div");
        const p1 = document.createElement("div");
        p1.textContent = data.message;
        const p2 = document.createElement("div");
        const b = document.createElement("span");
        b.className = "big-bytes";
        b.textContent = "合并产量 " + m.merged_output + " 件（" + m.front_shift_no + " " +
          m.front_output + " + " + m.back_shift_no + " " + m.back_output +
          "）；本次 MERGE 帧写入 " + data.wal_bytes + " 字节并 fsync。";
        p2.appendChild(b);
        wrap.appendChild(p1);
        wrap.appendChild(p2);
        setResult(box, "ok", wrap);
        toast("撤销成功：仅合并 " + m.front_shift_no + "+" + m.back_shift_no +
          "，产量 " + m.merged_output + "，写入 " + data.wal_bytes + " B", "ok");
      }
      await refresh();
      if (targetNo) doQuery(targetNo);
    });

  // 故障注入：让下一笔写入写到一半报错（服务不退出），以及“存储恢复（不重启）”
  $("#form-fault").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const no = $("#form-fault").elements.shift_no.value.trim();
    const box = $("#fault-result");
    try {
      const data = await api("/api/debug/fault", {
        method: "POST", body: { mode: "half_write", shift_no: no || null },
      });
      setResult(box, "warn", "已武装：" + (data.message || "") +
        " 现在提交一次换班即可看到写入失败，页面将显示拒写原因。");
    } catch (e) {
      setResult(box, "err", "注入失败：" + e.message);
    }
  });

  $("#form-fault-recover").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const box = $("#fault-result");
    try {
      const data = await api("/api/debug/clear-fault", { method: "POST", body: {} });
      setResult(box, "ok", data.message || "故障已解除");
      await refresh();
    } catch (e) {
      setResult(box, "err", "解除失败：" + e.message);
    }
  });

  // 查询表单单独绑定（上面的 bindForm 不适用其返回渲染）
  $("#form-query").addEventListener("submit", (ev) => {
    ev.preventDefault();
    doQuery($("#form-query").elements.shift_no.value.trim());
  });

  // 故障注入：调用后服务会被杀掉，fetch 大概率抛连接错误——这正是预期。
  $("#form-crash").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const no = $("#form-crash").elements.shift_no.value.trim();
    if (!no) return;
    if (!window.confirm("将对班号 " + no + " 构造半笔撤销并立即强退服务进程，确定继续？\n" +
      "随后请运行 docker compose restart 或 samples/run_local.sh 的重启步骤。")) return;
    const box = $("#crash-result");
    setResult(box, "warn", "已触发半写注入，等待服务进程退出（本请求不会收到响应）…");
    try {
      await api("/api/debug/crash-half-undo", { method: "POST", body: { shift_no: no } });
    } catch (e) {
      setResult(box, "warn", "连接已中断（预期）：WAL 中留下半笔 MERGE 帧，服务已被 SIGKILL。" +
        "请挂原数据卷重启；恢复后 " + no + " 两侧原班仍在、已确认计件不少，且仍可撤销。");
      toast("服务已按样例设计强退，请重启后刷新", "warn");
    }
  });

  // 给操作表单声明 api 路径
  $("#form-open").dataset.api = "/api/open";
  $("#form-change").dataset.api = "/api/change";
  $("#form-report").dataset.api = "/api/report";
  $("#form-undo").dataset.api = "/api/undo";

  refresh();
  setInterval(refresh, 3000);
})();
