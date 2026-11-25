(() => {
  "use strict";

  const C = window.InsureOpsCore;
  const announcer = document.getElementById("polite-announcer");
  const toastRegion = document.getElementById("toast-region");
  const validator = C.setupAccessibleValidation(announcer);

  const slipSearchForm = document.getElementById("slip-search-form");
  const slipFilterInput = document.getElementById("slip-filter-input");
  const slipReasonBtns = [...document.querySelectorAll(".spine-chip")];
  const slipCountNote = document.getElementById("slip-count-note");
  const refreshFolioBtn = document.getElementById("refresh-folio-btn");
  const slipIndexList = document.getElementById("slip-index-list");

  const tabController = C.bindTabs(document.querySelector(".folio-tablist"));
  const tabDossier = document.getElementById("tab-dossier");
  const countEndorsements = document.getElementById("count-endorsements");
  const countGoldbook = document.getElementById("count-goldbook");
  const folioBanner = document.getElementById("folio-fetch-banner");

  const dossierHeading = document.getElementById("dossier-claim-heading");
  const dossierSubline = document.getElementById("dossier-subline");
  const dossierStamp = document.getElementById("dossier-exception-stamp");
  const sendToCopilotBtn = document.getElementById("send-to-copilot-btn");

  const reconcileVerdict = document.getElementById("reconcile-verdict-badge");
  const valPaid = document.getElementById("val-paid");
  const valReserve = document.getElementById("val-reserve");
  const valExpected = document.getElementById("val-expected");
  const valIncurred = document.getElementById("val-incurred");
  const valVariance = document.getElementById("val-variance");
  const valLossDesc = document.getElementById("val-loss-desc");
  const valOcrScore = document.getElementById("val-ocr-score");
  const valClaimDate = document.getElementById("val-claim-date");
  const valSourcePath = document.getElementById("val-source-path");
  const toggleSourcePathBtn = document.getElementById("toggle-source-path-btn");
  const valSourcePathFull = document.getElementById("val-source-path-full");

  const policyAuthPill = document.getElementById("policy-authority-pill");
  const policyDossierFields = document.getElementById("policy-dossier-fields");
  const authorityRatioLabel = document.getElementById("authority-ratio-label");
  const authorityFillRect = document.getElementById("authority-fill-rect");
  const siblingClaimsList = document.getElementById("sibling-claims-list");

  const folioErrorSummary = document.getElementById("folio-error-summary");
  const folioErrorMsg = document.getElementById("folio-error-msg");
  const endorsementForm = document.getElementById("endorsement-form");
  const formClaimId = document.getElementById("form-claim-id");
  const overrideSchedule = document.getElementById("override-schedule");
  const inPaid = document.getElementById("in-paid");
  const inReserve = document.getElementById("in-reserve");
  const inIncurred = document.getElementById("in-incurred");
  const overrideBalanceReadout = document.getElementById("override-balance-readout");
  const balanceIncurredBtn = document.getElementById("balance-incurred-btn");
  const inRationale = document.getElementById("in-rationale");
  const commitEndorsementBtn = document.getElementById("commit-endorsement-btn");

  const endorsementsTbody = document.getElementById("endorsements-tbody");
  const goldbookTbody = document.getElementById("goldbook-tbody");
  const goldbookSummaryCopy = document.getElementById("goldbook-summary-copy");
  const gbFilterBtns = [...document.querySelectorAll(".gb-filter-chip")];
  const gbCountAll = document.getElementById("gb-count-all");
  const gbCountActive = document.getElementById("gb-count-active");
  const gbCountCancelled = document.getElementById("gb-count-cancelled");

  const presetPolicyBtn = document.getElementById("preset-policy-btn");
  const presetClaimBtn = document.getElementById("preset-claim-btn");

  const copilotStateTag = document.getElementById("copilot-state-tag");
  const copilotFeed = document.getElementById("copilot-feed");
  const copilotForm = document.getElementById("copilot-composer-form");
  const copilotPromptBox = document.getElementById("copilot-prompt-box");
  const copilotSendBtn = document.getElementById("copilot-send-btn");
  const copilotStopBtn = document.getElementById("copilot-stop-btn");
  const copilotClearBtn = document.getElementById("copilot-clear-btn");

  const confirmDialog = document.getElementById("folio-confirm-dialog");
  const dialogMsg = document.getElementById("dialog-msg");
  const dialogKv = document.getElementById("dialog-kv");
  const dialogCancelBtn = document.getElementById("dialog-cancel-btn");
  const dialogConfirmBtn = document.getElementById("dialog-confirm-btn");

  // Explicit top-layer dismissal, IME Enter-to-send guard, and aria-invalid sync
  confirmDialog.closedBy = "any";
  confirmDialog.addEventListener("cancel", (e) => {
    e.preventDefault();
    C.closeTopLayer(confirmDialog, "cancel");
  });
  copilotPromptBox.addEventListener("keydown", (e) => {
    if (e.isComposing) return;
    if (e.key === "Enter" && !e.shiftKey) {
      e.preventDefault();
      copilotForm.requestSubmit();
    }
  });

  const state = {
    claims: [],
    filtered: [],
    selectedId: null,
    reasonFilter: "ALL",
    portfolioPolicies: [],
    gbStatusFilter: "ALL",
    policyCache: new Map(),
    history: [],
    abortController: null,
    pendingPayload: null,
  };

  function extractBasename(pathStr) {
    const raw = String(pathStr || "").trim();
    if (!raw) return "-";
    const parts = raw.split(/[\\/]/).filter(Boolean);
    return parts.length ? parts[parts.length - 1] : raw;
  }

  function getCachedPolicyContext(policyId) {
    const key = String(policyId || "").trim().toUpperCase();
    if (!key || key === "UNKNOWN") {
      return Promise.resolve({ policy: null, claims: [] });
    }
    if (!state.policyCache.has(key)) {
      const pending = C.fetchPolicyContext(key).catch((err) => {
        state.policyCache.delete(key);
        throw err;
      });
      state.policyCache.set(key, pending);
    }
    return state.policyCache.get(key);
  }

  toggleSourcePathBtn?.addEventListener("click", () => {
    const isExpanded = toggleSourcePathBtn.getAttribute("aria-expanded") === "true";
    const next = !isExpanded;
    toggleSourcePathBtn.setAttribute("aria-expanded", String(next));
    toggleSourcePathBtn.textContent = next ? "Hide Path" : "Full Path";
    valSourcePathFull.hidden = !next;
  });

  function setBanner(msg = "") {
    folioBanner.textContent = msg;
    folioBanner.hidden = !msg;
  }

  function showFormError(msg = "") {
    folioErrorMsg.textContent = msg;
    folioErrorSummary.hidden = !msg;
    if (msg) folioErrorSummary.focus();
  }

  function syncFieldValidity(el, announce = false) {
    el.setAttribute("aria-invalid", String(!el.checkValidity()));
    validator.syncAria(el, announce);
  }

  function checkOverrideMath() {
    inIncurred.setCustomValidity("");
    if (overrideSchedule.disabled) {
      overrideBalanceReadout.textContent = "";
      return true;
    }
    const p = C.parseCents(inPaid.value);
    const r = C.parseCents(inReserve.value);
    const inc = C.parseCents(inIncurred.value);
    if (p === null || r === null || inc === null) {
      overrideBalanceReadout.textContent = "Enter valid non-negative USD figures.";
      return false;
    }
    const exp = p + r;
    const diff = Math.abs(exp - inc);
    overrideBalanceReadout.textContent = `Paid + Reserve = $${(exp / 100).toFixed(2)} (Diff $${(
      diff / 100
    ).toFixed(2)})`;
    if (diff > 1) {
      inIncurred.setCustomValidity("Endorsed Incurred must match Paid + Reserve within $0.01.");
      return false;
    }
    return true;
  }

  function toggleOverrideSchedule() {
    const picked = endorsementForm.querySelector('input[name="decision"]:checked');
    const isOverride = Boolean(picked && picked.value === "OVERRIDE_VALUES");
    overrideSchedule.disabled = !isOverride;
    overrideSchedule.hidden = !isOverride;
    if (!isOverride) inIncurred.setCustomValidity("");
    [inPaid, inReserve, inIncurred].forEach((el) => syncFieldValidity(el));
    checkOverrideMath();
  }

  async function renderPolicyFile(policyId, claimIncurredRaw) {
    const updateAuthorityMeter = (rawAmount) => {
      const amount = Math.max(0, Number(rawAmount || 0));
      const capPct = (amount / 1000000) * 100;
      const fillPx = Math.min(360, Math.round((amount / 1250000) * 360));
      authorityRatioLabel.textContent = `${capPct.toFixed(1)}% of $1M`;
      authorityFillRect.setAttribute("width", String(fillPx));
      authorityFillRect.classList.toggle("is-over-cap", amount > 1000000);
    };
    updateAuthorityMeter(claimIncurredRaw);

    if (!policyId || policyId === "UNKNOWN") {
      policyAuthPill.textContent = "Unmapped Policy";
      policyAuthPill.className = "verdict-pill is-fault";
      const note = document.createElement("p");
      note.className = "empty-copy";
      note.textContent = "No policy ID attached to extracted claim slip.";
      policyDossierFields.replaceChildren(note);
      const li = document.createElement("li");
      li.className = "empty-copy";
      li.textContent = "No sibling claims without mapped policy.";
      siblingClaimsList.replaceChildren(li);
      return;
    }

    policyAuthPill.textContent = `Querying ${policyId}...`;
    policyAuthPill.className = "verdict-pill";
    try {
      const data = await getCachedPolicyContext(policyId);
      if (!data.policy) {
        policyAuthPill.textContent = "Missing Policy";
        policyAuthPill.className = "verdict-pill is-fault";
        const warn = document.createElement("p");
        warn.className = "empty-copy";
        warn.textContent = `Policy ${policyId} not found in Unity Catalog submissions or history.`;
        policyDossierFields.replaceChildren(warn);
      } else {
        const pol = data.policy;
        const limitAmt = Number(pol.limit_amount || 0);
        updateAuthorityMeter(limitAmt);
        const withinCap = limitAmt <= 1000000;
        policyAuthPill.textContent = withinCap
          ? `${pol.policy_status} · Within $1M`
          : `${pol.policy_status} · Referral Cap`;
        policyAuthPill.className = withinCap ? "verdict-pill is-clean" : "verdict-pill is-fault";

        const dl = document.createElement("dl");
        dl.className = "policy-kv-list";
        const rows = [
          ["Insured Entity", pol.insured_name || "Redacted"],
          ["Producing Broker", pol.broker_name || "Direct"],
          ["Coverage Line", `${pol.coverage_line || "Property"} (${pol.policy_year || "-"})`],
          ["Written Premium", C.formatMoney(pol.written_premium, pol.currency)],
          ["Policy Limit", C.formatMoney(pol.limit_amount, pol.currency)],
          ["Total Insured Value", C.formatMoney(pol.tiv_amount, pol.currency)],
        ];
        dl.replaceChildren(
          ...rows.map(([k, v]) => {
            const div = document.createElement("div");
            div.className = "acct-row";
            const dt = document.createElement("dt");
            dt.textContent = k;
            const dd = document.createElement("dd");
            dd.className =
              k.includes("Premium") || k.includes("Limit") || k.includes("Value") ? "mono-text" : "";
            dd.textContent = String(v);
            div.replaceChildren(dt, dd);
            return div;
          })
        );
        policyDossierFields.replaceChildren(dl);
      }

      const polCur = data.policy?.currency || "USD";
      const sibs = Array.isArray(data.claims) ? data.claims : [];
      if (sibs.length) {
        siblingClaimsList.replaceChildren(
          ...sibs.map((sc) => {
            const li = document.createElement("li");
            li.textContent = `${sc.claim_id} (${
              sc.validation_status || sc.effective_status || "LOGGED"
            }) · ${C.formatMoney(sc.incurred_amount, sc.currency || polCur)}`;
            return li;
          })
        );
      } else {
        const li = document.createElement("li");
        li.className = "empty-copy";
        li.textContent = "Zero sibling claims filed on this policy.";
        siblingClaimsList.replaceChildren(li);
      }
    } catch (err) {
      policyAuthPill.textContent = "Lookup Error";
      policyAuthPill.className = "verdict-pill is-fault";
      const p = document.createElement("p");
      p.className = "empty-copy";
      p.textContent = err.message;
      policyDossierFields.replaceChildren(p);
    }
  }

  function updateDynamicCopilotPresets(claim) {
    if (!presetPolicyBtn || !presetClaimBtn || !claim) return;
    const pid = claim.policy_id && claim.policy_id !== "UNKNOWN" ? claim.policy_id : "";
    if (pid) {
      presetPolicyBtn.textContent = `${pid} Summary`;
      presetPolicyBtn.dataset.prompt = `Summarize ${pid} terms and effective claim status.`;
    } else {
      presetPolicyBtn.textContent = "Unmapped Policy";
      presetPolicyBtn.dataset.prompt = `How should unmapped claim ${claim.claim_id} be handled under underwriting policy checks?`;
    }
    presetClaimBtn.textContent = `Diagnose ${claim.claim_id}`;
    presetClaimBtn.dataset.prompt = `Analyze ${claim.claim_id} Paid, Reserve, and Incurred amounts and suggest override values if needed.`;
  }

  function selectSlip(claim) {
    if (!claim) {
      state.selectedId = null;
      dossierHeading.textContent = "No Open Quarantine Slips";
      dossierSubline.textContent = "Adjust the search filter or inspect the Endorsement Audit tab.";
      dossierStamp.textContent = "NONE";
      dossierStamp.className = "stamp-tag";
      sendToCopilotBtn.disabled = true;
      commitEndorsementBtn.disabled = true;
      return;
    }

    state.selectedId = claim.claim_id;
    formClaimId.value = claim.claim_id;
    showFormError("");

    dossierHeading.textContent = `${claim.claim_id} · ${claim.policy_id || "UNMAPPED"}`;
    dossierSubline.textContent = `Region ${claim.region || "UNKNOWN"} · Extracted loss date ${
      claim.claim_date || "Unavailable"
    }`;

    const rsn = String(claim.quarantine_reason || "QUARANTINED");
    dossierStamp.textContent = rsn;
    dossierStamp.className =
      rsn === "MATH_RECONCILIATION_MISMATCH" || rsn === "NEGATIVE_AMOUNT"
        ? "stamp-tag is-fault"
        : "stamp-tag";

    const isMissingAmt = (v) =>
      v === null || v === undefined || String(v).trim() === "" || Number.isNaN(Number(v));
    const paidMissing = isMissingAmt(claim.paid_amount);
    const reserveMissing = isMissingAmt(claim.reserve_amount);
    const incurredMissing = isMissingAmt(claim.incurred_amount);
    const hasNullAmount =
      paidMissing || reserveMissing || incurredMissing || rsn === "NULL_OR_MALFORMED_AMOUNT";

    const paidCents = paidMissing ? 0 : Math.round(Number(claim.paid_amount) * 100);
    const reserveCents = reserveMissing ? 0 : Math.round(Number(claim.reserve_amount) * 100);
    const incurredCents = incurredMissing ? 0 : Math.round(Number(claim.incurred_amount) * 100);
    const expectedCents = paidCents + reserveCents;
    const varianceCents = Math.abs(expectedCents - incurredCents);
    const expected = expectedCents / 100;
    const variance =
      claim.reconciliation_variance !== undefined && claim.reconciliation_variance !== null
        ? Number(claim.reconciliation_variance)
        : varianceCents / 100;
    const mathClean = !hasNullAmount && varianceCents <= 1;
    const hasNegative =
      (!paidMissing && paidCents < 0) ||
      (!reserveMissing && reserveCents < 0) ||
      (!incurredMissing && incurredCents < 0);

    valPaid.textContent = C.formatMoney(claim.paid_amount, "USD", { nullLabel: "Missing (NULL)" });
    valReserve.textContent = C.formatMoney(claim.reserve_amount, "USD", {
      nullLabel: "Missing (NULL)",
    });
    valExpected.textContent =
      paidMissing || reserveMissing ? "N/A" : C.formatUsd(expected.toFixed(2));
    valIncurred.textContent = C.formatMoney(claim.incurred_amount, "USD", {
      nullLabel: "Missing (NULL)",
    });
    valVariance.textContent = hasNullAmount ? "N/A" : C.formatUsd(variance.toFixed(2));

    valPaid.classList.toggle("is-fault-val", paidMissing || paidCents < 0);
    valReserve.classList.toggle("is-fault-val", reserveMissing || reserveCents < 0);
    valIncurred.classList.toggle("is-fault-val", incurredMissing || incurredCents < 0);
    valVariance.classList.toggle("is-fault-val", hasNullAmount || !mathClean);

    const conf = Number(claim.min_confidence);
    const hasConf =
      claim.min_confidence !== null && claim.min_confidence !== undefined && !Number.isNaN(conf);
    const lowOcr = hasConf && conf < 0.85;
    valOcrScore.textContent = hasConf
      ? lowOcr
        ? `${conf.toFixed(2)} (< 0.85)`
        : conf.toFixed(2)
      : "N/A";
    valOcrScore.classList.toggle("is-fault-val", lowOcr);

    if (hasNullAmount) {
      reconcileVerdict.textContent = "Missing Amount";
      reconcileVerdict.className = "verdict-pill is-fault";
    } else if (!mathClean) {
      reconcileVerdict.textContent = `Mismatch ${C.formatUsd(variance.toFixed(2))}`;
      reconcileVerdict.className = "verdict-pill is-fault";
    } else if (hasNegative) {
      reconcileVerdict.textContent = "Negative Amount Fault";
      reconcileVerdict.className = "verdict-pill is-fault";
    } else if (lowOcr) {
      reconcileVerdict.textContent = "Math OK · Low OCR";
      reconcileVerdict.className = "verdict-pill is-warn";
    } else if (!claim.policy_id || claim.policy_id === "UNKNOWN") {
      reconcileVerdict.textContent = "Math OK · Unmapped";
      reconcileVerdict.className = "verdict-pill is-warn";
    } else {
      reconcileVerdict.textContent = "Reconciled";
      reconcileVerdict.className = "verdict-pill is-clean";
    }

    valLossDesc.textContent = claim.loss_description || "No loss narrative recorded.";
    valClaimDate.textContent = claim.claim_date || "-";

    const fullPath = String(claim.source_path || "").trim();
    const baseName = fullPath ? extractBasename(fullPath) : "-";
    valSourcePath.textContent = baseName;
    valSourcePath.title = fullPath;
    valSourcePathFull.textContent = fullPath || "-";
    valSourcePathFull.hidden = true;
    const hasLongPath = Boolean(fullPath && baseName !== fullPath);
    toggleSourcePathBtn.hidden = !hasLongPath;
    toggleSourcePathBtn.setAttribute("aria-expanded", "false");
    toggleSourcePathBtn.textContent = "Full Path";

    endorsementForm.reset();
    formClaimId.value = claim.claim_id;
    inPaid.value = C.formatDecimalInput(claim.paid_amount);
    inReserve.value = C.formatDecimalInput(claim.reserve_amount);
    const pCents = C.parseCents(inPaid.value);
    const rCents = C.parseCents(inReserve.value);
    inIncurred.value =
      pCents !== null && rCents !== null
        ? ((pCents + rCents) / 100).toFixed(2)
        : C.formatDecimalInput(claim.incurred_amount);
    toggleOverrideSchedule();

    sendToCopilotBtn.disabled = false;
    commitEndorsementBtn.disabled = false;
    updateDynamicCopilotPresets(claim);

    slipIndexList.querySelectorAll(".slip-btn").forEach((b) => {
      if (b.dataset.claimId === claim.claim_id) b.setAttribute("aria-current", "true");
      else b.removeAttribute("aria-current");
    });

    renderPolicyFile(claim.policy_id, claim.incurred_amount);
  }

  function renderSlipIndex(items) {
    state.filtered = items;
    slipCountNote.textContent = `${items.length} open ${items.length === 1 ? "slip" : "slips"}`;

    if (!items.length) {
      const li = document.createElement("li");
      li.className = "slip-empty";
      li.textContent = "No quarantined slips match your active filter.";
      slipIndexList.replaceChildren(li);
      selectSlip(null);
      return;
    }

    const active = items.find((c) => c.claim_id === state.selectedId) || items[0];
    const nodes = items.map((item) => {
      const li = document.createElement("li");
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "slip-btn";
      btn.dataset.claimId = item.claim_id;
      if (item.claim_id === active.claim_id) btn.setAttribute("aria-current", "true");

      const top = document.createElement("span");
      top.className = "slip-btn-top";
      const idEl = document.createElement("span");
      idEl.className = "slip-btn-id";
      idEl.textContent = item.claim_id;
      const amtEl = document.createElement("span");
      amtEl.className = "slip-btn-amt";
      amtEl.textContent = C.formatUsd(item.incurred_amount);
      top.replaceChildren(idEl, amtEl);

      const meta = document.createElement("span");
      meta.className = "slip-btn-meta";
      meta.textContent = `${item.policy_id || "UNKNOWN"} · ${item.region || "UNKNOWN"}`;

      const rsn = document.createElement("span");
      rsn.className = "slip-btn-reason";
      rsn.textContent = item.quarantine_reason || "QUARANTINED";

      btn.replaceChildren(top, meta, rsn);
      btn.addEventListener("click", () => {
        tabController.activate(tabDossier, { moveFocus: false });
        selectSlip(item);
      });
      li.appendChild(btn);
      return li;
    });

    slipIndexList.replaceChildren(...nodes);
    selectSlip(active);
  }

  function applyFilter() {
    const q = slipFilterInput.value.trim().toUpperCase();
    const list = state.claims.filter((c) => {
      if (state.reasonFilter !== "ALL" && c.quarantine_reason !== state.reasonFilter) return false;
      if (q) {
        const hay = `${c.claim_id || ""} ${c.policy_id || ""} ${c.region || ""}`.toUpperCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
    renderSlipIndex(list);
  }

  function renderGoldPolicyDetailContent(detailCell, summaryPolicy, contextData) {
    const pol = contextData?.policy || summaryPolicy;
    const polCur = pol?.currency || summaryPolicy.currency || "USD";
    const claims = Array.isArray(contextData?.claims) ? contextData.claims : [];

    const scd2Strip = document.createElement("div");
    scd2Strip.className = "gold-scd2-strip";
    const metaPairs = [
      ["Insured", pol?.insured_name || "Redacted"],
      ["Broker", pol?.broker_name || "Direct"],
      [
        "Policy Term Premium",
        `${C.formatMoney(pol?.written_premium ?? summaryPolicy.written_premium, polCur)} (${
          pol?.policy_year || summaryPolicy.policy_year || "-"
        })`,
      ],
      ["Policy Limit", C.formatMoney(pol?.limit_amount || 0, polCur)],
      ["TIV", C.formatMoney(pol?.tiv_amount ?? summaryPolicy.tiv_amount, polCur)],
    ];
    scd2Strip.replaceChildren(
      ...metaPairs.map(([label, val]) => {
        const span = document.createElement("span");
        span.className = "gold-scd2-kv";
        const strong = document.createElement("strong");
        strong.textContent = `${label}: `;
        const txt = document.createTextNode(String(val));
        span.replaceChildren(strong, txt);
        return span;
      })
    );

    const claimsHeading = document.createElement("p");
    claimsHeading.className = "gold-claims-title";
    claimsHeading.textContent = `Associated Claims (${claims.length})`;

    const nodes = [scd2Strip, claimsHeading];
    if (claims.length) {
      const ul = document.createElement("ul");
      ul.className = "gold-claims-sublist";
      ul.replaceChildren(
        ...claims.map((cl) => {
          const li = document.createElement("li");
          li.className = "gold-claim-item";

          const left = document.createElement("span");
          left.className = "mono-text";
          left.textContent = `${cl.claim_id} (${cl.claim_date || "-"})`;

          const statusTxt = String(cl.effective_status || cl.validation_status || "LOGGED");
          const statusPill = document.createElement("span");
          statusPill.className =
            statusTxt === "QUARANTINED" || statusTxt === "REJECTED"
              ? "verdict-pill is-fault"
              : "verdict-pill is-clean";
          statusPill.textContent = statusTxt;

          const right = document.createElement("span");
          right.className = "gold-claim-desc";
          const claimCur = cl.currency || polCur;
          const effAmt = C.formatMoney(cl.effective_incurred_amount ?? cl.incurred_amount, claimCur);
          const descText = cl.loss_description ? ` · ${cl.loss_description}` : "";
          right.textContent = `Paid ${C.formatMoney(
            cl.paid_amount,
            claimCur
          )} + Reserve ${C.formatMoney(cl.reserve_amount, claimCur)} = ${effAmt}${descText}`;

          li.replaceChildren(left, statusPill, right);
          return li;
        })
      );
      nodes.push(ul);
    } else {
      const emptyNote = document.createElement("p");
      emptyNote.className = "empty-copy";
      emptyNote.textContent = "Zero claims recorded on this policy in current or historical terms.";
      nodes.push(emptyNote);
    }

    detailCell.replaceChildren(...nodes);
  }

  function renderGoldBookRows() {
    const items = state.portfolioPolicies.filter((p) => {
      const status = String(p.policy_status || "ACTIVE").toUpperCase();
      if (state.gbStatusFilter === "ACTIVE") return status === "ACTIVE";
      if (state.gbStatusFilter === "CANCELLED") return status === "CANCELLED";
      return true;
    });

    if (!items.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = 6;
      td.className = "empty-cell";
      td.textContent = "No policies match the selected status filter.";
      tr.replaceChildren(td);
      goldbookTbody.replaceChildren(tr);
      return;
    }

    const rowNodes = [];
    items.forEach((p) => {
      const status = String(p.policy_status || "ACTIVE").toUpperCase();
      const isCancelled = status === "CANCELLED";
      const isOrphan = status === "ORPHAN_CLAIM";
      const prem = Number(p.written_premium || 0);
      const incAmt = Number(p.total_incurred || 0);
      const safeId = String(p.policy_id || "").replace(/[^A-Za-z0-9_-]/g, "_");
      const detailId = `gold-detail-${safeId}`;

      const tr = document.createElement("tr");
      tr.className = "gold-policy-row";

      const th = document.createElement("th");
      th.scope = "row";
      const toggleBtn = document.createElement("button");
      toggleBtn.type = "button";
      toggleBtn.className = "gold-expand-btn";
      toggleBtn.setAttribute("aria-expanded", "false");
      toggleBtn.setAttribute("aria-controls", detailId);

      const chev = document.createElement("span");
      chev.className = "gold-chevron";
      chev.setAttribute("aria-hidden", "true");
      chev.textContent = ">";

      const labelWrap = document.createElement("span");
      const idStrong = document.createElement("strong");
      idStrong.textContent = p.policy_id;
      const covSpan = document.createElement("span");
      covSpan.className = "gold-cov-label";
      covSpan.textContent = ` (${p.coverage_line || "Property"})`;
      labelWrap.replaceChildren(idStrong, covSpan);

      toggleBtn.replaceChildren(chev, labelWrap);
      th.appendChild(toggleBtn);

      const stTd = document.createElement("td");
      const stWrap = document.createElement("div");
      stWrap.className = "gold-status-cell";
      const stPill = document.createElement("span");
      stPill.className = isCancelled || isOrphan ? "verdict-pill is-fault" : "verdict-pill is-clean";
      stPill.textContent = isCancelled ? "CANCELLED" : status;
      const regSpan = document.createElement("span");
      regSpan.className = "gold-region-tag mono-text";
      regSpan.textContent = p.region || "";
      stWrap.replaceChildren(stPill, regSpan);
      stTd.appendChild(stWrap);

      const prTd = document.createElement("td");
      prTd.className = "num-col";
      prTd.textContent = C.formatMoney(p.written_premium, p.currency);
      if (isCancelled) {
        const sub = document.createElement("span");
        sub.className = "gold-cell-sub";
        sub.textContent = "In-force (cancelled)";
        prTd.appendChild(sub);
      }

      const incTd = document.createElement("td");
      incTd.className = "num-col";
      incTd.textContent = C.formatMoney(p.total_incurred, p.currency);

      const lrTd = document.createElement("td");
      lrTd.className = "num-col";
      if (isCancelled) {
        const runoffPill = document.createElement("span");
        runoffPill.className = "verdict-pill is-fault";
        runoffPill.textContent = "Run-off";
        lrTd.appendChild(runoffPill);
      } else if (isOrphan) {
        const orphanPill = document.createElement("span");
        orphanPill.className = "verdict-pill is-fault";
        orphanPill.textContent = "Unmapped";
        lrTd.appendChild(orphanPill);
      } else if (prem > 0) {
        lrTd.textContent = `${((incAmt / prem) * 100).toFixed(1)}%`;
      } else {
        lrTd.textContent = "0.0%";
      }

      const cntTd = document.createElement("td");
      cntTd.className = "num-col";
      cntTd.textContent = String(p.claim_count ?? 0);

      tr.replaceChildren(th, stTd, prTd, incTd, lrTd, cntTd);

      const detailRow = document.createElement("tr");
      detailRow.id = detailId;
      detailRow.className = "gold-claims-detail-row";
      detailRow.hidden = true;
      const detailCell = document.createElement("td");
      detailCell.colSpan = 6;
      detailCell.className = "gold-claims-detail-cell";
      const loadingCopy = document.createElement("p");
      loadingCopy.className = "empty-copy";
      loadingCopy.textContent = `Loading claims and SCD2 policy history for ${p.policy_id}...`;
      detailCell.appendChild(loadingCopy);
      detailRow.appendChild(detailCell);

      let isOpen = false;
      let loadedOnce = false;

      const ensureLoaded = async () => {
        if (loadedOnce) return;
        try {
          const data = await getCachedPolicyContext(p.policy_id);
          loadedOnce = true;
          renderGoldPolicyDetailContent(detailCell, p, data);
        } catch (err) {
          const errP = document.createElement("p");
          errP.className = "empty-copy";
          errP.textContent = err.message || "Unable to load policy claims.";
          detailCell.replaceChildren(errP);
        }
      };

      const setOpen = (open) => {
        detailRow.hidden = !open;
        tr.classList.toggle("is-expanded", open);
        toggleBtn.setAttribute("aria-expanded", String(open));
        if (open) ensureLoaded();
      };

      tr.addEventListener("click", (e) => {
        const fromBtn = e.target.closest(".gold-expand-btn");
        if (e.target.closest("a, button") && !fromBtn) return;
        isOpen = !isOpen;
        setOpen(isOpen);
      });

      rowNodes.push(tr, detailRow);
    });

    goldbookTbody.replaceChildren(...rowNodes);
  }

  async function refreshAll() {
    setBanner("");
    state.policyCache.clear();
    const partialErrors = [];
    try {
      const [qData, histData, portData] = await Promise.all([
        C.fetchQuarantine(),
        C.fetchHistory(30).catch((err) => {
          partialErrors.push(err.message || "Failed to load endorsement history.");
          return { items: [] };
        }),
        C.fetchPortfolio().catch((err) => {
          partialErrors.push(err.message || "Failed to load Gold portfolio.");
          return { totals: null, policies: [] };
        }),
      ]);
      if (partialErrors.length) setBanner(partialErrors.join(" "));

      state.claims = Array.isArray(qData.items) ? qData.items : [];
      applyFilter();

      const histItems = Array.isArray(histData.items) ? histData.items : [];
      countEndorsements.textContent = String(histItems.length);
      if (histItems.length) {
        endorsementsTbody.replaceChildren(
          ...histItems.map((h) => {
            const tr = document.createElement("tr");
            const th = document.createElement("th");
            th.scope = "row";
            th.textContent = `${h.claim_id} · ${h.policy_id || "UNKNOWN"}`;

            const stTd = document.createElement("td");
            const pill = document.createElement("span");
            pill.className =
              h.effective_status === "REJECTED" ? "verdict-pill is-fault" : "verdict-pill is-clean";
            pill.textContent = h.effective_status || h.review_decision || "REVIEWED";
            stTd.appendChild(pill);

            const incTd = document.createElement("td");
            incTd.className = "num-col";
            if (
              h.incurred_amount !== undefined &&
              h.incurred_amount !== null &&
              String(h.incurred_amount) !== String(h.effective_incurred_amount)
            ) {
              const oldSpan = document.createElement("span");
              oldSpan.className = "struck-usd";
              oldSpan.textContent = C.formatUsd(h.incurred_amount);
              const newSpan = document.createElement("span");
              newSpan.textContent = C.formatUsd(h.effective_incurred_amount);
              incTd.replaceChildren(oldSpan, newSpan);
            } else {
              incTd.textContent = C.formatUsd(h.effective_incurred_amount);
            }

            const noteTd = document.createElement("td");
            noteTd.textContent = `${h.reviewer_principal || "underwriter"}: ${
              h.review_rationale || ""
            }`;

            tr.replaceChildren(th, stTd, incTd, noteTd);
            return tr;
          })
        );
      } else {
        const tr = document.createElement("tr");
        const td = document.createElement("td");
        td.colSpan = 4;
        td.className = "empty-cell";
        td.textContent = "No endorsements committed yet.";
        tr.replaceChildren(td);
        endorsementsTbody.replaceChildren(tr);
      }

      const polItems = Array.isArray(portData.policies) ? portData.policies : [];
      state.portfolioPolicies = polItems;
      countGoldbook.textContent = String(polItems.length);

      const activeCount = polItems.filter(
        (p) => String(p.policy_status || "ACTIVE").toUpperCase() === "ACTIVE"
      ).length;
      const cancelledCount = polItems.filter(
        (p) => String(p.policy_status || "").toUpperCase() === "CANCELLED"
      ).length;
      const orphanCount = polItems.length - activeCount - cancelledCount;
      if (gbCountAll) gbCountAll.textContent = String(polItems.length);
      if (gbCountActive) gbCountActive.textContent = String(activeCount);
      if (gbCountCancelled) gbCountCancelled.textContent = String(cancelledCount);

      if (portData.totals) {
        const statusParts = [`${activeCount} Active`];
        if (cancelledCount) statusParts.push(`${cancelledCount} Cancelled (Run-off)`);
        if (orphanCount) statusParts.push(`${orphanCount} Orphan Claim`);
        const curTotals = Array.isArray(portData.totals_by_currency)
          ? portData.totals_by_currency
          : [];
        let moneySummary = "";
        if (curTotals.length > 1) {
          moneySummary = curTotals
            .map(
              (c) =>
                `${c.currency}: ${C.formatMoney(c.total_premium, c.currency)} premium · ${C.formatMoney(
                  c.total_incurred,
                  c.currency
                )} incurred (${c.loss_ratio_pct}% LR)`
            )
            .join(" | ");
        } else {
          const singleCur = curTotals[0]?.currency || portData.totals.currency || "USD";
          moneySummary = `${C.formatMoney(
            portData.totals.total_premium,
            singleCur
          )} in-force premium · ${C.formatMoney(
            portData.totals.total_incurred,
            singleCur
          )} incurred (${portData.totals.loss_ratio_pct}% loss ratio)`;
        }
        goldbookSummaryCopy.textContent = `${statusParts.join(" · ")} · ${moneySummary}. Click any policy row to expand claims.`;
      }
      renderGoldBookRows();
    } catch (err) {
      setBanner(err.message || "Failed to synchronize with FastAPI endpoints.");
    }
  }

  gbFilterBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      state.gbStatusFilter = btn.dataset.gbStatus || "ALL";
      gbFilterBtns.forEach((b) => b.setAttribute("aria-pressed", String(b === btn)));
      renderGoldBookRows();
    });
  });

  slipReasonBtns.forEach((btn) => {
    btn.addEventListener("click", () => {
      state.reasonFilter = btn.dataset.reason || "ALL";
      slipReasonBtns.forEach((b) => b.setAttribute("aria-pressed", String(b === btn)));
      applyFilter();
    });
  });

  slipSearchForm.addEventListener("submit", (e) => {
    e.preventDefault();
    applyFilter();
  });
  slipFilterInput.addEventListener("input", applyFilter);
  refreshFolioBtn.addEventListener("click", refreshAll);

  endorsementForm.querySelectorAll('input[name="decision"]').forEach((r) => {
    r.addEventListener("change", toggleOverrideSchedule);
  });
  [inPaid, inReserve, inIncurred].forEach((el) => {
    el.addEventListener("input", () => {
      checkOverrideMath();
      syncFieldValidity(inIncurred);
    });
  });
  balanceIncurredBtn.addEventListener("click", () => {
    const p = C.parseCents(inPaid.value);
    const r = C.parseCents(inReserve.value);
    if (p !== null && r !== null) {
      inIncurred.value = ((p + r) / 100).toFixed(2);
      checkOverrideMath();
      syncFieldValidity(inIncurred, true);
    }
  });

  document.querySelectorAll(".phrase-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      inRationale.value = btn.dataset.rationale || "";
      inRationale.focus();
      syncFieldValidity(inRationale);
    });
  });

  async function commitPayload(payload) {
    commitEndorsementBtn.disabled = true;
    showFormError("");
    try {
      const res = await C.submitHitlDecision(payload);
      C.showToast(toastRegion, announcer, `Endorsed ${res.claim_id} -> ${res.effective_status}.`);
      await refreshAll();
    } catch (err) {
      showFormError(err.message);
      if (err.status === 409) refreshAll();
    } finally {
      commitEndorsementBtn.disabled = false;
    }
  }

  endorsementForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    showFormError("");
    checkOverrideMath();

    if (!endorsementForm.checkValidity()) {
      const bad = endorsementForm.querySelector(":invalid");
      if (bad) {
        validator.flagElement(bad);
        syncFieldValidity(bad, true);
        bad.focus();
      }
      showFormError("Resolve validation errors on the Endorsement Schedule before committing.");
      return;
    }

    const picked = endorsementForm.querySelector('input[name="decision"]:checked');
    const payload = {
      claim_id: formClaimId.value,
      decision: picked ? picked.value : "",
      rationale: inRationale.value.trim(),
    };
    if (payload.decision === "OVERRIDE_VALUES") {
      payload.override_paid = inPaid.value.trim();
      payload.override_reserve = inReserve.value.trim();
      payload.override_incurred = inIncurred.value.trim();
    }

    if (C.requiresDestructiveConfirm(payload)) {
      state.pendingPayload = payload;
      dialogMsg.textContent =
        payload.decision === "REJECT"
          ? `Confirm permanent rejection of ${payload.claim_id}.`
          : `Confirm high-value override >= $50,000.00 on ${payload.claim_id}.`;
      const rows = [
        ["Claim", payload.claim_id],
        ["Determination", payload.decision],
        [
          "Endorsed Incurred",
          payload.override_incurred ? C.formatUsd(payload.override_incurred) : "As extracted",
        ],
        ["Rationale", payload.rationale],
      ];
      dialogKv.replaceChildren(
        ...rows.map(([k, v]) => {
          const wrap = document.createElement("div");
          const dt = document.createElement("dt");
          dt.textContent = k;
          const dd = document.createElement("dd");
          dd.textContent = v;
          wrap.replaceChildren(dt, dd);
          return wrap;
        })
      );
      confirmDialog.showModal();
      return;
    }

    await commitPayload(payload);
  });

  dialogCancelBtn.addEventListener("click", () => {
    state.pendingPayload = null;
    C.closeTopLayer(confirmDialog, "cancel");
  });
  dialogConfirmBtn.addEventListener("click", async () => {
    const payload = state.pendingPayload;
    state.pendingPayload = null;
    await C.closeTopLayer(confirmDialog, "confirm");
    if (payload) await commitPayload(payload);
  });

  /* Copilot SSE Stream */
  function appendFeedTurn(roleName, text, isAgent) {
    const empty = copilotFeed.querySelector(".empty-copy");
    if (empty) empty.remove();
    const article = document.createElement("article");
    article.className = isAgent ? "feed-msg" : "feed-msg feed-msg-user";
    const r = document.createElement("p");
    r.className = "feed-role";
    r.textContent = roleName;
    const p = document.createElement("p");
    p.className = "feed-body";
    p.textContent = text;
    const act = document.createElement("div");
    act.className = "feed-actions";
    article.replaceChildren(r, p, act);
    copilotFeed.appendChild(article);
    copilotFeed.scrollTop = copilotFeed.scrollHeight;
    return { p, act };
  }

  function applySuggestedOverride(sugg) {
    const ov = endorsementForm.querySelector('input[value="OVERRIDE_VALUES"]');
    if (ov) {
      ov.checked = true;
      toggleOverrideSchedule();
    }
    if (sugg.paid !== null) inPaid.value = sugg.paid;
    if (sugg.reserve !== null) inReserve.value = sugg.reserve;
    if (sugg.incurred !== null) inIncurred.value = sugg.incurred;
    checkOverrideMath();
    [inPaid, inReserve, inIncurred].forEach((el) => syncFieldValidity(el));
    C.showToast(toastRegion, announcer, "Copied Copilot override amounts into Endorsement Schedule.");
  }

  document.querySelectorAll(".preset-btn").forEach((b) => {
    b.addEventListener("click", () => {
      copilotPromptBox.value = b.dataset.prompt || "";
      copilotPromptBox.focus();
    });
  });

  sendToCopilotBtn.addEventListener("click", () => {
    const c = state.claims.find((x) => x.claim_id === state.selectedId);
    if (!c) return;
    copilotPromptBox.value =
      `Review quarantined slip ${c.claim_id} (${c.policy_id || "UNKNOWN"}, Paid ${C.formatUsd(
        c.paid_amount
      )}, Reserve ${C.formatUsd(c.reserve_amount)}, Incurred ${C.formatUsd(
        c.incurred_amount
      )}, Exception ${c.quarantine_reason}). Suggest exact reconciled values if an endorsement is needed.`;
    copilotForm.requestSubmit();
  });

  copilotStopBtn.addEventListener("click", () => state.abortController?.abort());
  copilotClearBtn.addEventListener("click", () => {
    state.abortController?.abort();
    state.history = [];
    const p = document.createElement("p");
    p.className = "empty-copy";
    p.textContent = "Copilot transcript cleared. Ask about any active slip or policy.";
    copilotFeed.replaceChildren(p);
  });

  copilotForm.addEventListener("submit", async (e) => {
    e.preventDefault();
    const prompt = copilotPromptBox.value.trim();
    if (!prompt) return;

    state.abortController?.abort();
    const ctrl = new AbortController();
    state.abortController = ctrl;

    state.history.push({ role: "user", content: prompt });
    appendFeedTurn("Underwriter", prompt, false);
    copilotPromptBox.value = "";

    const turn = appendFeedTurn("InsureOps Copilot", "", true);
    copilotStateTag.textContent = "Streaming...";
    copilotSendBtn.disabled = true;
    copilotStopBtn.hidden = false;

    try {
      const assembled = await C.streamAgent({
        history: state.history,
        signal: ctrl.signal,
        onDelta: (txt) => {
          turn.p.textContent = txt;
          copilotFeed.scrollTop = copilotFeed.scrollHeight;
        },
        onDone: (finalText, custom) => {
          turn.p.textContent = finalText;
          const extras = [];
          if (custom?.bind_refused) {
            const pill = document.createElement("span");
            pill.className = "verdict-pill is-fault";
            pill.textContent = "Bind Cap Refused (>$1M)";
            extras.push(pill);
          }
          if (custom?.pii_redacted) {
            const pill = document.createElement("span");
            pill.className = "verdict-pill is-clean";
            pill.textContent = "PII Masked";
            extras.push(pill);
          }
          const sugg = C.extractAgentOverrideSuggestion(finalText);
          if (sugg) {
            const btn = document.createElement("button");
            btn.type = "button";
            btn.className = "btn btn-outline btn-sm";
            btn.textContent = "Copy Suggestion to Override";
            btn.addEventListener("click", () => applySuggestedOverride(sugg));
            extras.push(btn);
          }
          turn.act.replaceChildren(...extras);
        },
        onError: (msg) => {
          turn.p.textContent = msg;
        },
      });
      if (assembled) state.history.push({ role: "assistant", content: assembled });
    } catch (err) {
      turn.p.textContent =
        err && err.name === "AbortError" ? "[Stream halted by underwriter]" : err.message;
    } finally {
      if (state.abortController === ctrl) state.abortController = null;
      copilotStateTag.textContent = "Idle";
      copilotSendBtn.disabled = false;
      copilotStopBtn.hidden = true;
    }
  });

  refreshAll();
})();
