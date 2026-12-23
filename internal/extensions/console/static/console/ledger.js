// Pure-v2 3-State Effect Ledger, Pending Approvals, and Opaque Interactions renderer.

import { fill, h, short } from "./ui.js";

/** Renders pending approvals, open interactions, and the 3-state effect ledger table. */
export function renderLedger(container, view, device) {
  if (!view) {
    fill(container, h("div", { class: "muted" }, "Select or create a session to inspect its 3-state Effect Ledger."));
    return;
  }

  const approvals = [...view.approvals.values()];
  const interactions = [...view.interactions.values()];
  const effects = [...view.effects.values()];

  const approvalCards = approvals.map((a) =>
    h(
      "div",
      { class: "card-box" },
      h("div", { class: "row" }, h("span", { class: "badge PENDING" }, "APPROVAL"), h("span", { class: "mono" }, short(a.effectId))),
      h("div", { style: "margin:6px 0" }, a.summary || "High-risk effect awaiting decision"),
      h(
        "div",
        { class: "row" },
        h(
          "button",
          {
            class: "primary",
            onclick: () => device.decide(view.sessionId, a.effectId, true),
          },
          "Approve",
        ),
        h(
          "button",
          {
            class: "danger",
            onclick: () => device.decide(view.sessionId, a.effectId, false),
          },
          "Deny",
        ),
      ),
    ),
  );

  const interactionCards = interactions.map((it) => {
    const input = h("input", { class: "grow", placeholder: '{"choice":"confirm"}' });
    return h(
      "div",
      { class: "card-box" },
      h(
        "div",
        { class: "row" },
        h("span", { class: "badge UNKNOWN" }, "INTERACTION"),
        h("span", { class: "mono" }, short(it.interactionId)),
        h("span", { class: "muted mono" }, `v${it.version}`),
      ),
      h(
        "div",
        { class: "row", style: "margin-top:8px" },
        input,
        h(
          "button",
          {
            class: "primary",
            onclick: () => device.respondInteraction(view.sessionId, it.interactionId, `resp_${Date.now()}`, input.value || "{}"),
          },
          "Respond",
        ),
      ),
    );
  });

  const rows = effects.map((eff) =>
    h(
      "tr",
      {},
      h("td", { class: "mono" }, short(eff.effectId)),
      h("td", { class: "mono" }, eff.adapterId || "—"),
      h("td", { class: "mono" }, eff.recipient || "—"),
      h("td", { class: "mono" }, `${eff.deliveryNo} / e${eff.dispatchEpoch}`),
      h("td", {}, h("span", { class: `badge ${eff.outcome}` }, eff.outcome)),
      h(
        "td",
        {},
        eff.outcome === "PENDING" && !eff.cancelled
          ? h(
              "button",
              {
                class: "danger",
                onclick: () => device.cancelEffect(view.sessionId, eff.effectId),
              },
              "Cancel",
            )
          : h("span", { class: "muted mono" }, eff.cancelled ? "cancelled" : "settled"),
      ),
    ),
  );

  fill(
    container,
    approvalCards.length ? h("h4", {}, `Pending Approvals (${approvalCards.length})`) : null,
    ...approvalCards,
    interactionCards.length ? h("h4", {}, `Open Interactions (${interactionCards.length})`) : null,
    ...interactionCards,
    h("h4", {}, `Effect Ledger (${effects.length})`),
    effects.length
      ? h(
          "table",
          { class: "yledger" },
          h(
            "thead",
            {},
            h(
              "tr",
              {},
              h("th", {}, "Effect ID"),
              h("th", {}, "Adapter"),
              h("th", {}, "Recipient"),
              h("th", {}, "Delivery / Epoch"),
              h("th", {}, "Outcome Knowledge"),
              h("th", {}, "Action"),
            ),
          ),
          h("tbody", {}, ...rows),
        )
      : h("div", { class: "muted" }, "No dispatched effects observed in this session yet."),
  );
}
