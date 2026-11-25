(() => {
  "use strict";

  const SVG_NS = "http://www.w3.org/2000/svg";

  function parseCents(raw) {
    const text = String(raw ?? "").replace(/[$,\s]/g, "").trim();
    if (!/^\d+(?:\.\d{1,2})?$/.test(text)) {
      return null;
    }
    const [whole, frac = ""] = text.split(".");
    return Number(whole) * 100 + Number(frac.padEnd(2, "0"));
  }

  function formatMoney(raw, currency = "USD", options = {}) {
    const code = String(currency || "USD").trim().toUpperCase() || "USD";
    const text = raw === null || raw === undefined ? "" : String(raw).trim();
    const num = Number(text);
    if (!text || Number.isNaN(num)) {
      if (options.nullLabel !== undefined) {
        return options.nullLabel;
      }
      return formatMoney(0, code);
    }
    try {
      return new Intl.NumberFormat("en-US", {
        style: "currency",
        currency: code,
        currencyDisplay: "narrowSymbol",
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      }).format(num);
    } catch {
      return `${code} ${num.toLocaleString("en-US", {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      })}`;
    }
  }

  function formatUsd(raw) {
    return formatMoney(raw, "USD");
  }

  function formatDecimalInput(raw) {
    const text = String(raw ?? "").trim();
    const num = Number(text);
    if (!text || Number.isNaN(num) || num < 0) {
      return "";
    }
    return num.toFixed(2);
  }

  function createSvgIcon(name) {
    const svg = document.createElementNS(SVG_NS, "svg");
    svg.setAttribute("viewBox", "0 0 20 20");
    svg.setAttribute("width", "16");
    svg.setAttribute("height", "16");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "1.75");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    svg.setAttribute("aria-hidden", "true");

    const addPath = (d) => {
      const p = document.createElementNS(SVG_NS, "path");
      p.setAttribute("d", d);
      svg.appendChild(p);
    };

    if (name === "alert") {
      addPath("M10 3L18 17H2L10 3Z");
      addPath("M10 8.5V12");
      addPath("M10 14.5H10.01");
    } else if (name === "check") {
      addPath("M4.5 10.5L8.2 14.2L15.5 6.5");
    } else {
      addPath("M3.5 6H16.5M3.5 10H16.5M3.5 14H11.5");
    }
    return svg;
  }

  async function apiJson(url, options = {}) {
    const resp = await fetch(url, options);
    const data = await resp.json().catch(() => ({}));
    if (!resp.ok) {
      const err = new Error(data.detail || `Request failed (HTTP ${resp.status}).`);
      err.status = resp.status;
      err.payload = data;
      throw err;
    }
    return data;
  }

  function fetchQuarantine(claimId = "") {
    const qs = new URLSearchParams({ limit: "50" });
    if (claimId && claimId.trim()) {
      qs.set("claim_id", claimId.trim());
    }
    return apiJson(`/hitl/quarantine?${qs.toString()}`);
  }

  function fetchPolicyContext(policyId) {
    const clean = encodeURIComponent(String(policyId || "").trim().toUpperCase());
    return apiJson(`/hitl/policy/${clean}`);
  }

  function fetchHistory(limit = 30) {
    return apiJson(`/hitl/history?limit=${encodeURIComponent(String(limit))}`);
  }

  function fetchPortfolio() {
    return apiJson("/hitl/portfolio?limit=25");
  }

  function submitHitlDecision(payload) {
    return apiJson("/hitl/decision", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
  }

  function requiresDestructiveConfirm(payload) {
    if (!payload) return false;
    if (payload.decision === "REJECT") return true;
    if (payload.decision === "OVERRIDE_VALUES") {
      const incurredCents = parseCents(payload.override_incurred);
      return incurredCents !== null && incurredCents >= 5000000;
    }
    return false;
  }

  function extractAgentOverrideSuggestion(text) {
    const content = String(text || "");
    if (!content) return null;
    const cleaned = content.replace(/[*_`]+/g, "");

    const findLastLabelAmount = (labelRegex) => {
      let lastCents = null;
      for (const m of cleaned.matchAll(labelRegex)) {
        const cents = parseCents(m[1]);
        if (cents !== null) lastCents = cents;
      }
      return lastCents === null ? null : (lastCents / 100).toFixed(2);
    };

    const amt = "(?:[$€£]|(?:USD|EUR|GBP)\\s*)?\\s*([\\d,]+(?:\\.\\d{1,2})?)";
    const paid = findLastLabelAmount(
      new RegExp(`\\bpaid(?:\\s+amount)?\\s*(?:of|:|=|is|to)?\\s*${amt}`, "gi")
    );
    const reserve = findLastLabelAmount(
      new RegExp(`\\breserve(?:\\s+amount)?\\s*(?:of|:|=|is|to)?\\s*${amt}`, "gi")
    );
    let incurred = findLastLabelAmount(
      new RegExp(`\\bincurred(?:\\s+amount)?\\s*(?:of|:|=|is|to)?\\s*${amt}`, "gi")
    );

    if (paid !== null && reserve !== null && incurred === null) {
      incurred = ((parseCents(paid) + parseCents(reserve)) / 100).toFixed(2);
    }
    if (paid === null && reserve === null && incurred === null) {
      return null;
    }
    return { paid, reserve, incurred };
  }

  async function streamAgent({ history, signal, onDelta, onDone, onError }) {
    const resp = await fetch("/api/invocations", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ input: history.slice(-10), stream: true }),
      signal,
    });
    if (!resp.ok || !resp.body) {
      const errPayload = await resp.json().catch(() => ({}));
      throw new Error(errPayload.detail || `Agent invocation failed (HTTP ${resp.status}).`);
    }

    const reader = resp.body.getReader();
    const decoder = new TextDecoder("utf-8");
    let buffer = "";
    let assembled = "";

    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const frames = buffer.split(/\r?\n\r?\n/);
      buffer = frames.pop() || "";

      for (const frame of frames) {
        const lines = frame.split(/\r?\n/);
        for (const line of lines) {
          if (!line || line.startsWith(":") || !line.startsWith("data:")) continue;
          const rawData = line.slice(5).trim();
          if (!rawData || rawData === "[DONE]") continue;
          let evt;
          try {
            evt = JSON.parse(rawData);
          } catch {
            continue;
          }
          if (evt.type === "response.output_text.delta" && typeof evt.delta === "string") {
            assembled += evt.delta;
            onDelta?.(assembled);
          } else if (evt.type === "response.output_item.done") {
            const finalText = evt.item?.content?.[0]?.text || evt.item?.text || assembled;
            assembled = finalText;
            onDone?.(finalText, evt.custom_outputs || null);
          } else if (evt.type === "error") {
            onError?.(evt.message || "Agent streaming error.");
          }
        }
      }
    }
    return assembled;
  }

  function setupAccessibleValidation(announcerEl) {
    const flagged = new WeakSet();
    const announced = new WeakSet();
    const supportsUserInvalid = CSS.supports("selector(:user-invalid)");
    let announceTimer;
    let announcedField;

    const linkError = (el, shown) => {
      const errorId = el.dataset.error;
      if (!errorId) return;
      const ids = (el.getAttribute("aria-describedby") || "")
        .split(/\s+/)
        .filter((id) => id && id !== errorId);
      if (shown) ids.push(errorId);
      if (ids.length) el.setAttribute("aria-describedby", ids.join(" "));
      else el.removeAttribute("aria-describedby");
    };

    const spokenText = (node) => {
      const copy = node.cloneNode(true);
      copy.querySelectorAll('[aria-hidden="true"]').forEach((n) => n.remove());
      return (copy.textContent || "").replace(/\s+/g, " ").trim();
    };

    const announceError = (el) => {
      if (!announcerEl) return;
      const errorEl = document.getElementById(el.dataset.error || "");
      if (!errorEl) return;
      const label = el.labels?.[0] ? `${spokenText(el.labels[0])}: ` : "";
      clearTimeout(announceTimer);
      announcerEl.textContent = "";
      announcedField = el;
      announceTimer = setTimeout(() => {
        announcerEl.textContent = label + spokenText(errorEl);
      }, 400);
    };

    const syncAria = (el, shouldAnnounce = false) => {
      if (!el || !el.matches?.("input, select, textarea")) return;
      if (el.disabled) {
        el.setAttribute("aria-invalid", "false");
        el.classList.remove("user-invalid-fallback", "user-valid-fallback");
        linkError(el, false);
        flagged.delete(el);
        announced.delete(el);
        return;
      }
      const isInvalid = supportsUserInvalid
        ? el.matches(":user-invalid")
        : flagged.has(el) && !el.validity.valid;
      if (isInvalid) {
        if (shouldAnnounce && !announced.has(el)) {
          announceError(el);
          announced.add(el);
        }
        el.setAttribute("aria-invalid", "true");
        el.classList.add("user-invalid-fallback");
        el.classList.remove("user-valid-fallback");
        linkError(el, true);
        flagged.add(el);
      } else if (flagged.has(el) || el.getAttribute("aria-invalid") !== "true") {
        el.setAttribute("aria-invalid", "false");
        el.classList.remove("user-invalid-fallback");
        linkError(el, false);
        flagged.delete(el);
        announced.delete(el);
        if (announcedField === el && announcerEl) {
          clearTimeout(announceTimer);
          announcerEl.textContent = "";
        }
      }
    };

    document.querySelectorAll("input, select, textarea").forEach((el) => syncAria(el));

    // Validate on blur only once user actually typed something (or after failed submit)
    document.addEventListener(
      "blur",
      (e) => {
        if (e.target.matches?.("input, select, textarea")) {
          const val = String(e.target.value || "").trim();
          if (val !== "" || flagged.has(e.target)) {
            if (!supportsUserInvalid && !e.target.validity.valid) flagged.add(e.target);
            syncAria(e.target, true);
          }
        }
      },
      true
    );

    document.addEventListener("input", (e) => {
      if (e.target.hasAttribute?.("aria-invalid")) {
        syncAria(e.target);
      }
    });

    document.addEventListener(
      "invalid",
      (e) => {
        flagged.add(e.target);
        announced.add(e.target);
        syncAria(e.target);
      },
      true
    );

    document.addEventListener(
      "reset",
      (e) => {
        setTimeout(() => {
          [...e.target.elements].forEach((el) => {
            flagged.delete(el);
            announced.delete(el);
            syncAria(el);
          });
        });
      },
      true
    );

    return { syncAria, flagElement: (el) => flagged.add(el) };
  }

  function bindTabs(tablistEl, onActivate) {
    if (!tablistEl) return;
    const tabs = [...tablistEl.querySelectorAll('[role="tab"]')];
    const panels = tabs
      .map((t) => document.querySelector(`[aria-labelledby="${t.id}"]`))
      .filter(Boolean);

    const activate = (targetTab, { moveFocus = false } = {}) => {
      if (!targetTab) return;
      tabs.forEach((tab) => {
        const selected = tab === targetTab;
        tab.setAttribute("aria-selected", String(selected));
        tab.toggleAttribute("focusgroupstart", selected);
        tab.tabIndex = selected ? 0 : -1;
      });
      panels.forEach((panel) => {
        const owns = panel.getAttribute("aria-labelledby") === targetTab.id;
        if (owns) {
          panel.removeAttribute("hidden");
          panel.tabIndex = 0;
        } else {
          panel.hidden = "until-found";
          panel.removeAttribute("tabindex");
        }
      });
      if (moveFocus) targetTab.focus();
      onActivate?.(targetTab.id);
    };

    tabs.forEach((tab) => {
      tab.addEventListener("click", () => activate(tab));
    });
    panels.forEach((panel) => {
      panel.addEventListener("beforematch", () => {
        const owner = tabs.find((t) => t.id === panel.getAttribute("aria-labelledby"));
        if (owner) activate(owner);
      });
    });
    tablistEl.addEventListener("keydown", (event) => {
      if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(event.key)) return;
      const idx = tabs.indexOf(document.activeElement);
      if (idx === -1) return;
      event.preventDefault();
      let next = idx;
      if (event.key === "ArrowRight") next = (idx + 1) % tabs.length;
      else if (event.key === "ArrowLeft") next = (idx - 1 + tabs.length) % tabs.length;
      else if (event.key === "Home") next = 0;
      else if (event.key === "End") next = tabs.length - 1;
      activate(tabs[next], { moveFocus: true });
    });

    return { activate };
  }

  let cachedDisplayTransitionSupport;
  function canTransitionDisplay() {
    if (cachedDisplayTransitionSupport !== undefined) return cachedDisplayTransitionSupport;
    if (!window.CSS?.supports?.("transition-behavior", "allow-discrete") || !document.body) {
      return false;
    }
    const probe = document.createElement("div");
    probe.setAttribute("aria-hidden", "true");
    probe.style.setProperty("transition", "display 1s allow-discrete", "important");
    probe.style.setProperty("display", "block");
    document.body.appendChild(probe);
    getComputedStyle(probe).display;
    probe.style.setProperty("display", "none");
    cachedDisplayTransitionSupport = getComputedStyle(probe).display === "block";
    probe.remove();
    return cachedDisplayTransitionSupport;
  }

  function supportsTopLayerExit() {
    return Boolean(window.CSS?.supports?.("overlay", "auto") && canTransitionDisplay());
  }

  async function closeTopLayer(element, returnValue = "") {
    if (!element || element.hasAttribute("data-closing")) return;
    if (!supportsTopLayerExit()) {
      element.setAttribute("data-closing", "");
      const anims =
        typeof element.getAnimations === "function" ? element.getAnimations({ subtree: true }) : [];
      if (anims.length > 0) {
        await Promise.race([
          Promise.allSettled(anims.map((a) => a.finished)),
          new Promise((r) => setTimeout(r, 350)),
        ]);
      }
      if (!element.hasAttribute("data-closing")) return;
      element.removeAttribute("data-closing");
    }
    if (typeof element.close === "function" && element.open) {
      element.close(returnValue);
    } else if (typeof element.hidePopover === "function") {
      try {
        element.hidePopover();
      } catch {
        // Ignore already closed popover
      }
    }
  }

  function showToast(toastRegion, announcerEl, message, isError = false) {
    if (!toastRegion) return;
    const priorFocus = document.activeElement;
    const card = document.createElement("div");
    card.className = isError ? "toast-card toast-error" : "toast-card toast-ok";
    card.setAttribute("popover", "manual");
    card.setAttribute("role", isError ? "alert" : "status");

    const body = document.createElement("div");
    body.className = "toast-body";
    const iconWrap = document.createElement("span");
    iconWrap.className = "toast-icon";
    iconWrap.appendChild(createSvgIcon(isError ? "alert" : "check"));
    const msgSpan = document.createElement("span");
    msgSpan.className = "toast-msg";
    msgSpan.textContent = message;
    body.replaceChildren(iconWrap, msgSpan);

    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "toast-dismiss-btn";
    btn.textContent = "Dismiss";

    let hideTimer = null;
    const clearHideTimer = () => {
      if (hideTimer !== null) {
        clearTimeout(hideTimer);
        hideTimer = null;
      }
    };

    const dismissToast = async (restoreFocus = false) => {
      clearHideTimer();
      const focusInside = card.contains(document.activeElement);
      await closeTopLayer(card);
      card.remove();
      if (restoreFocus && focusInside && typeof priorFocus?.focus === "function" && priorFocus.isConnected) {
        priorFocus.focus();
      }
    };

    const scheduleAutoHide = () => {
      if (isError) return;
      clearHideTimer();
      hideTimer = setTimeout(() => {
        if (card.matches(":focus-within")) {
          scheduleAutoHide();
          return;
        }
        dismissToast(false);
      }, 4800);
    };

    btn.addEventListener("click", () => {
      dismissToast(true);
    });
    card.addEventListener("pointerenter", clearHideTimer);
    card.addEventListener("pointerleave", scheduleAutoHide);
    card.addEventListener("focusin", clearHideTimer);
    card.addEventListener("focusout", scheduleAutoHide);

    card.replaceChildren(body, btn);
    toastRegion.replaceChildren(card);
    if (typeof card.showPopover === "function") {
      card.showPopover();
    } else {
      card.setAttribute("open", "");
    }
    scheduleAutoHide();

    if (typeof document.body.ariaNotify === "function") {
      document.body.ariaNotify(message);
    } else if (announcerEl) {
      announcerEl.textContent = message;
    }
  }

  window.InsureOpsCore = {
    parseCents,
    formatMoney,
    formatUsd,
    formatDecimalInput,
    createSvgIcon,
    fetchQuarantine,
    fetchPolicyContext,
    fetchHistory,
    fetchPortfolio,
    submitHitlDecision,
    requiresDestructiveConfirm,
    extractAgentOverrideSuggestion,
    streamAgent,
    setupAccessibleValidation,
    bindTabs,
    canTransitionDisplay,
    closeTopLayer,
    showToast,
  };
})();
