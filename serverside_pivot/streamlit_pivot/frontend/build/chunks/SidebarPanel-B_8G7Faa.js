import { j as e, I as $, a1 as ke, a2 as Ur, a3 as Vr, a4 as Ct, a5 as ot, a6 as Kr, a7 as Yr, a8 as Gt, a9 as Zr, aa as Gr, ab as He, ac as st, ad as dt, E as Xr, ae as qr, af as Jr, ag as Qr, ah as Je, ai as sr, aj as en, ak as Xt, T as ne, al as tn, am as rn, an as nn, ao as ln } from "./index-CRtBHPW4.js";
import { a as de, R as p } from "./charts-DthW1Q8W.js";
const on = ({ column: t, theme: n, styles: o, onFilter: i, currentFilter: l, options: x, optionMeta: f, onSearchOptions: j, onLoadMoreOptions: y, onOpen: E }) => {
  const [s, b] = de.useState(!1), W = l && (l.conditions || l.value), P = () => b(!1), M = () => {
    const z = !s;
    b(z), z && typeof E == "function" && E(t.id);
  };
  return /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column" }, children: [
    /* @__PURE__ */ e.jsxs(
      "div",
      {
        style: {
          ...o.columnItem,
          cursor: "pointer",
          background: s ? n.select : "transparent",
          borderLeft: W ? `3px solid ${n.primary}` : "3px solid transparent"
        },
        onClick: M,
        children: [
          /* @__PURE__ */ e.jsx("span", { style: { marginRight: "8px", opacity: 0.7, display: "flex" }, children: s ? /* @__PURE__ */ e.jsx($.ChevronDown, {}) : /* @__PURE__ */ e.jsx($.ChevronRight, {}) }),
          /* @__PURE__ */ e.jsxs("span", { style: { flex: 1, fontWeight: 500, display: "flex", alignItems: "center", gap: "6px" }, children: [
            W && /* @__PURE__ */ e.jsx($.Filter, { style: { fontSize: "12px", color: n.primary } }),
            ke(typeof t.header == "string" ? t.header : t.columnDef && typeof t.columnDef.header == "string" ? t.columnDef.header : t.id)
          ] })
        ]
      }
    ),
    s && /* @__PURE__ */ e.jsx("div", { style: { padding: "8px", borderBottom: `1px solid ${n.border}44` }, children: /* @__PURE__ */ e.jsx(
      Ur,
      {
        column: t,
        onFilter: i,
        currentFilter: l,
        options: x,
        optionMeta: f,
        onSearchOptions: j,
        onLoadMoreOptions: y,
        theme: n,
        onClose: P
      }
    ) })
  ] });
}, wt = ({ title: t, children: n, items: o, renderItem: i, theme: l, styles: x, initialExpanded: f = !0, count: j, onDrop: y, sectionId: E }) => {
  const [s, b] = de.useState(f), [W, P] = de.useState(f), [M, z] = de.useState(f), [m, C] = de.useState(!1), A = de.useRef(null);
  de.useEffect(() => {
    if (s) {
      P(!0);
      const w = setTimeout(() => z(!0), 220);
      return () => clearTimeout(w);
    }
    z(!1);
    const k = setTimeout(() => P(!1), 220);
    return () => clearTimeout(k);
  }, [s]);
  const T = Vr({
    count: o ? o.length : 0,
    getScrollElement: () => A.current,
    estimateSize: () => 32,
    overscan: 10,
    enabled: !!o && (s || W)
  }), N = (k) => {
    k.preventDefault(), C(!0);
  }, R = () => {
    C(!1);
  }, O = (k) => {
    k.preventDefault(), C(!1);
    const w = k.dataTransfer.getData("text/plain");
    y && w && y(w, E);
  }, a = (k) => {
    (k.key === "Enter" || k.key === " ") && (k.preventDefault(), b(
      /** @param {any} [prev] @returns {any} */
      (w) => !w
    ));
  };
  return /* @__PURE__ */ e.jsxs(
    "div",
    {
      "data-is-over": m ? "true" : void 0,
      style: {
        ...x.toolPanelSection,
        flex: s ? "0 1 auto" : "0 0 auto",
        minHeight: s ? "40px" : "32px",
        overflow: "hidden",
        // Prevent overlap
        borderRadius: m ? "8px" : void 0,
        background: m ? l.select || "rgba(37,99,235,0.08)" : void 0,
        boxShadow: m ? `inset 0 0 0 1.5px ${l.primary}` : void 0,
        transition: "background-color 140ms ease, box-shadow 140ms ease"
      },
      onDragOver: N,
      onDragLeave: R,
      onDrop: O,
      children: [
        /* @__PURE__ */ e.jsxs(
          "div",
          {
            role: "button",
            tabIndex: 0,
            "aria-expanded": s,
            className: "sp-btn sp-btn-ghost",
            style: { ...x.toolPanelSectionHeader, borderRadius: "6px" },
            onClick: () => b(!s),
            onKeyDown: a,
            children: [
              /* @__PURE__ */ e.jsx("span", { style: {
                marginRight: "8px",
                opacity: 0.72,
                display: "inline-flex",
                alignItems: "center",
                transform: s ? "rotate(90deg)" : "rotate(0deg)",
                transition: "transform 160ms var(--sp-ease-apple, cubic-bezier(0.22, 1, 0.36, 1))"
              }, children: /* @__PURE__ */ e.jsx($.ChevronRight, {}) }),
              /* @__PURE__ */ e.jsx("span", { style: { flex: 1 }, children: t }),
              j !== void 0 && /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", opacity: 0.7, background: l.hover, padding: "2px 7px", borderRadius: "10px", fontVariantNumeric: "tabular-nums" }, children: j })
            ]
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            className: "sp-disclosure-grid",
            "data-expanded": s ? "true" : "false",
            style: { pointerEvents: s ? "auto" : "none" },
            children: /* @__PURE__ */ e.jsx(
              "div",
              {
                ref: A,
                className: "sp-disclosure-inner",
                style: {
                  ...x.toolPanelList,
                  maxHeight: "300px",
                  overflowY: s && M ? "auto" : "hidden"
                },
                children: o ? /* @__PURE__ */ e.jsx("div", { style: {
                  height: `${T.getTotalSize()}px`,
                  width: "100%",
                  position: "relative"
                }, children: T.getVirtualItems().map(
                  /** @param {any} [virtualRow] @returns {any} */
                  (k) => /* @__PURE__ */ e.jsx(
                    "div",
                    {
                      style: {
                        position: "absolute",
                        top: 0,
                        left: 0,
                        width: "100%",
                        height: `${k.size}px`,
                        transform: `translateY(${k.start}px)`
                      },
                      children: i(o[k.index], k.index)
                    },
                    k.index
                  )
                ) }) : n
              }
            )
          }
        )
      ]
    }
  );
}, dr = ({ column: t, level: n, theme: o, styles: i, handlePinColumn: l, colSearch: x, selectedCols: f, setSelectedCols: j, onDrop: y, sectionId: E }) => {
  const [s, b] = de.useState(n < 1), [W, P] = de.useState(!1), [M, z] = de.useState(!1), m = de.useRef(null), C = t.columns && t.columns.length > 0, A = t.columnDef.header;
  let T = typeof A == "string" ? A : t.id;
  typeof T == "string" && T.startsWith("group_") && (T = t.id.replace("group_", "").split("|||").pop() || T), t.headerVal && (T = t.headerVal), T = ke(T);
  const N = t.getIsPinned(), R = t.getIsVisible(), O = C ? Ct(t) : [t.id], a = O.length > 0 && O.every((D) => f.has(D)), k = !a && O.some((D) => f.has(D));
  if (de.useEffect(() => {
    m.current && (m.current.indeterminate = k);
  }, [k]), x && !T.toLowerCase().includes(x.toLowerCase()))
    if (C) {
      const D = (H) => {
        const Z = H.columnDef.header;
        return (typeof Z == "string" ? Z : H.id).toLowerCase().includes(x.toLowerCase()) ? !0 : H.columns ? H.columns.some(D) : !1;
      };
      if (!D(t)) return null;
    } else
      return null;
  const w = (D) => {
    D.stopPropagation();
    const H = new Set(f), Z = C ? Ct(t) : [t.id];
    Z.every(
      /** @param {any} [id] @returns {any} */
      (U) => H.has(U)
    ) ? Z.forEach(
      /** @param {any} [id] @returns {any} */
      (U) => H.delete(U)
    ) : Z.forEach(
      /** @param {any} [id] @returns {any} */
      (U) => H.add(U)
    ), j(H);
  }, B = (D) => {
    if (D.stopPropagation(), C) {
      const H = Kr(t), Z = H.some(
        /** @param {any} [c] @returns {any} */
        (Q) => !Q.getIsVisible()
      );
      H.forEach(
        /** @param {any} [c] @returns {any} */
        (Q) => Q.toggleVisibility(Z)
      );
    } else
      t.toggleVisibility();
  }, _ = (D, H) => {
    D.stopPropagation(), l(t.id, H);
  }, Y = (D) => {
    z(!0), D.dataTransfer.setData("text/plain", t.id), D.dataTransfer.effectAllowed = "move";
  }, L = () => {
    z(!1);
  }, g = (D) => {
    D.preventDefault(), D.stopPropagation();
    const H = D.dataTransfer.getData("text/plain");
    H && y && H !== t.id && y(H, E, t.id);
  }, F = (D) => {
    D.key === "Enter" ? B(D) : D.key === " " ? (D.preventDefault(), w(D)) : D.altKey && D.key === "ArrowLeft" ? (D.preventDefault(), l(t.id, "left")) : D.altKey && D.key === "ArrowRight" ? (D.preventDefault(), l(t.id, "right")) : D.altKey && D.key === "ArrowDown" && (D.preventDefault(), l(t.id, !1));
  }, V = (D) => ({
    width: "20px",
    height: "20px",
    padding: "2px",
    background: D ? o.primary : "transparent",
    border: "none",
    cursor: "pointer",
    borderRadius: "4px",
    color: D ? "#fff" : o.textSec,
    display: "inline-flex",
    alignItems: "center",
    justifyContent: "center",
    opacity: D ? 1 : 0.72,
    transition: "background-color var(--sp-dur-fast, 140ms) ease, color var(--sp-dur-fast, 140ms) ease, opacity var(--sp-dur-fast, 140ms) ease"
  });
  return /* @__PURE__ */ e.jsxs(
    "div",
    {
      style: { display: "flex", flexDirection: "column", opacity: M ? 0.5 : 1 },
      draggable: !C,
      onDragStart: Y,
      onDragEnd: L,
      onDragOver: (D) => D.preventDefault(),
      onDrop: g,
      role: "treeitem",
      "aria-selected": a || k,
      "aria-expanded": s,
      children: [
        /* @__PURE__ */ e.jsxs(
          "div",
          {
            className: "sp-col-tree-row",
            style: {
              ...i.columnItem,
              gap: "5px",
              paddingRight: "6px",
              paddingLeft: `${n * 12 + 6}px`,
              minWidth: 0,
              background: a || k ? o.select : W ? o.hover : "transparent",
              borderLeft: N ? `3px solid ${o.primary}` : "3px solid transparent"
            },
            onMouseEnter: () => !(a || k) && P(!0),
            onMouseLeave: () => !(a || k) && P(!1),
            tabIndex: 0,
            onKeyDown: F,
            children: [
              /* @__PURE__ */ e.jsx(
                "input",
                {
                  ref: m,
                  type: "checkbox",
                  checked: a,
                  onChange: w,
                  onClick: (D) => D.stopPropagation(),
                  style: { margin: 0, cursor: "pointer", pointerEvents: "auto", flexShrink: 0 },
                  tabIndex: -1
                }
              ),
              !C && /* @__PURE__ */ e.jsx("span", { style: { cursor: "grab", display: "inline-flex", opacity: 0.55, flexShrink: 0 }, children: /* @__PURE__ */ e.jsx($.DragIndicator, {}) }),
              C && /* @__PURE__ */ e.jsx(
                "span",
                {
                  role: "button",
                  tabIndex: 0,
                  "aria-expanded": s,
                  "aria-label": s ? `Collapse ${T}` : `Expand ${T}`,
                  onClick: () => b(!s),
                  onKeyDown: (D) => {
                    (D.key === "Enter" || D.key === " ") && (D.preventDefault(), b(!s));
                  },
                  style: { cursor: "pointer", display: "inline-flex", opacity: 0.75, flexShrink: 0 },
                  children: s ? /* @__PURE__ */ e.jsx($.ChevronDown, {}) : /* @__PURE__ */ e.jsx($.ChevronRight, {})
                }
              ),
              /* @__PURE__ */ e.jsx(
                "span",
                {
                  onClick: B,
                  style: {
                    cursor: "pointer",
                    display: "inline-flex",
                    color: R ? o.primary : o.textSec,
                    opacity: R ? 1 : 0.5,
                    flexShrink: 0
                  },
                  title: R ? "Hide Column" : "Show Column",
                  "aria-label": R ? "Hide Column" : "Show Column",
                  children: R ? /* @__PURE__ */ e.jsx($.Visibility, {}) : /* @__PURE__ */ e.jsx($.VisibilityOff, {})
                }
              ),
              /* @__PURE__ */ e.jsxs(
                "span",
                {
                  style: {
                    flex: "1 1 0%",
                    minWidth: 0,
                    overflow: "hidden",
                    fontWeight: C ? 600 : 400,
                    cursor: C ? "pointer" : "default",
                    color: R ? o.text : o.textSec,
                    opacity: R ? 1 : 0.6,
                    display: "flex",
                    alignItems: "center",
                    gap: "4px"
                  },
                  onClick: () => C && b(!s),
                  title: T,
                  children: [
                    C && /* @__PURE__ */ e.jsx($.Group, { style: { fontSize: "13px", opacity: 0.8, flexShrink: 0 } }),
                    /* @__PURE__ */ e.jsx("span", { style: { minWidth: 0, overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: T })
                  ]
                }
              ),
              !C && /* @__PURE__ */ e.jsxs("div", { className: "pin-controls sp-col-pin-controls", "data-pinned": N || void 0, children: [
                /* @__PURE__ */ e.jsx("button", { type: "button", style: V(N === "left"), onClick: (D) => _(D, "left"), title: "Pin Column Left", "aria-label": "Pin Column Left", children: /* @__PURE__ */ e.jsx($.PinLeft, {}) }),
                /* @__PURE__ */ e.jsx("button", { type: "button", style: V(!N), onClick: (D) => _(D, !1), title: "Unpin Column", "aria-label": "Unpin Column", children: /* @__PURE__ */ e.jsx($.Unpin, {}) }),
                /* @__PURE__ */ e.jsx("button", { type: "button", style: V(N === "right"), onClick: (D) => _(D, "right"), title: "Pin Column Right", "aria-label": "Pin Column Right", children: /* @__PURE__ */ e.jsx($.PinRight, {}) })
              ] })
            ]
          }
        ),
        C && s && /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column" }, children: t.columns.filter(
          /** @param {any} [child] @returns {any} */
          (D) => ot(D, E)
        ).map(
          /** @param {any} [child] @returns {any} */
          (D) => /* @__PURE__ */ e.jsx(
            dr,
            {
              column: D,
              level: n + 1,
              theme: o,
              styles: i,
              handlePinColumn: l,
              colSearch: x,
              selectedCols: f,
              setSelectedCols: j,
              onDrop: y,
              sectionId: E
            },
            D.id
          )
        ) })
      ]
    }
  );
};
function an({
  panelId: t,
  panelLabel: n,
  size: o,
  onSizeChange: i,
  getSidebarWidth: l = null,
  onSidebarWidthChange: x = null,
  theme: f,
  outerStyle: j = {},
  contentStyle: y = {},
  children: E
}) {
  const s = p.useRef(null), b = p.useRef(null), W = p.useRef(null), P = p.useRef(null), M = p.useRef(null), z = p.useRef(null), m = p.useRef(null), [C, A] = p.useState(null), [T, N] = p.useState(null), R = p.useMemo(() => Yr(t), [t]), O = p.useMemo(
    () => Gt(t, o),
    [t, o]
  ), a = p.useRef(O);
  a.current = O;
  const k = p.useMemo(() => C ? Gt(t, {
    width: C.width !== void 0 ? C.width : O.width,
    height: C.height !== void 0 ? C.height : O.height
  }) : O, [C, t, O]), w = p.useCallback((L = !0) => {
    if (b.current) {
      const g = b.current;
      b.current = null, g(L);
    }
  }, []);
  p.useEffect(() => (() => w(!1)), [w]);
  const B = p.useCallback((L, g) => {
    if (!s.current || typeof i != "function") return;
    L.preventDefault(), L.stopPropagation(), w(!1);
    const F = s.current.getBoundingClientRect(), V = s.current.parentElement ? s.current.parentElement.getBoundingClientRect() : F, D = typeof l == "function" ? Number(l()) : NaN, H = Number.isFinite(D) ? Math.max(200, Math.min(600, Math.round(D))) : null, Z = H !== null ? Math.max(0, Math.round(H - V.width)) : 0, Q = typeof x == "function" && H !== null;
    H !== null && (a.current.width === null || z.current === null) && (z.current = H, m.current = Z);
    const U = H !== null ? z.current !== null ? Math.min(H, z.current) : H : null, ee = m.current !== null ? m.current : Z, zt = Q ? Math.max(R.minWidth, Math.min(R.maxWidth, 600 - ee)) : Math.max(R.minWidth, Math.min(R.maxWidth, Math.floor(V.width))), le = {
      startX: L.clientX,
      startY: L.clientY,
      startWidth: F.width,
      startHeight: F.height,
      startParentWidth: Math.floor(V.width),
      startSidebarWidth: H,
      baseSidebarWidth: U,
      chromeWidth: ee,
      canExpandSidebar: Q,
      maxWidth: zt,
      initialWidthProp: a.current.width
    }, we = document.body.style.cursor, We = document.body.style.userSelect;
    document.body.style.cursor = g === "both" ? "nwse-resize" : g === "width" ? "ew-resize" : "ns-resize", document.body.style.userSelect = "none", P.current = null, M.current = null, N(g);
    const Ce = () => {
      W.current = null, P.current && A(P.current), M.current !== null && typeof x == "function" && (x(M.current), M.current = null);
    }, fe = (Ae) => {
      const ge = Ae.clientX - le.startX, me = Ae.clientY - le.startY, Ve = {};
      if (g === "width" || g === "both" && (le.initialWidthProp !== null || Math.abs(ge) >= 3)) {
        const ve = Math.max(R.minWidth, Math.min(le.maxWidth, Math.round(le.startWidth + ge)));
        if (Ve.width = ve, s.current && (s.current.style.width = `${ve}px`), le.canExpandSidebar) {
          const pt = le.baseSidebarWidth !== null ? le.baseSidebarWidth : le.startSidebarWidth, ut = Math.max(
            pt,
            Math.min(600, ve + le.chromeWidth)
          );
          M.current = ut;
        }
      }
      if (g === "height" || g === "both") {
        const ve = Math.max(R.minHeight, Math.min(R.maxHeight, Math.round(le.startHeight + me)));
        Ve.height = ve, s.current && (s.current.style.height = `${ve}px`);
      }
      Object.keys(Ve).length !== 0 && (P.current = Ve, typeof window < "u" && typeof window.requestAnimationFrame == "function" ? W.current === null && (W.current = window.requestAnimationFrame(Ce)) : Ce());
    }, Re = (Ae = !0) => {
      W.current !== null && typeof window < "u" && typeof window.cancelAnimationFrame == "function" && (window.cancelAnimationFrame(W.current), W.current = null), document.body.style.cursor = we, document.body.style.userSelect = We, window.removeEventListener("mousemove", fe), window.removeEventListener("mouseup", ce), window.removeEventListener("blur", ce);
      const ge = P.current, me = M.current;
      P.current = null, M.current = null, N(null), A(null), Ae ? (me !== null && typeof x == "function" && x(me), ge && i(t, ge)) : s.current && (s.current.style.width = a.current.width === null ? "100%" : `${a.current.width}px`, s.current.style.height = `${a.current.height}px`);
    }, ce = () => w(!0);
    b.current = Re, window.addEventListener("mousemove", fe), window.addEventListener("mouseup", ce), window.addEventListener("blur", ce);
  }, [
    l,
    R.maxHeight,
    R.maxWidth,
    R.minHeight,
    R.minWidth,
    x,
    i,
    t,
    w
  ]), _ = p.useCallback((L, g) => {
    g && (g.preventDefault(), g.stopPropagation()), w(!1), typeof i == "function" && (L === "width" ? (i(t, { width: null }), z.current !== null && typeof x == "function" && (x(z.current), z.current = null, m.current = null)) : L === "height" ? i(t, { height: null }) : (i(t, { width: null, height: null }), z.current !== null && typeof x == "function" && (x(z.current), z.current = null, m.current = null)));
  }, [x, i, t, w]), Y = `${f.primary}55`;
  return /* @__PURE__ */ e.jsxs(
    "div",
    {
      ref: s,
      style: {
        position: "relative",
        flexShrink: 0,
        width: k.width === null ? "100%" : `${k.width}px`,
        maxWidth: "100%",
        height: `${k.height}px`,
        minHeight: `${R.minHeight}px`,
        maxHeight: `${R.maxHeight}px`,
        boxSizing: "border-box",
        overflow: "hidden",
        ...j
      },
      children: [
        /* @__PURE__ */ e.jsx(
          "div",
          {
            style: {
              width: "100%",
              height: "100%",
              overflow: "auto",
              boxSizing: "border-box",
              ...y
            },
            children: E
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            className: "sp-resize-handle",
            "data-resizing": T === "width" ? "true" : void 0,
            onMouseDown: (L) => B(L, "width"),
            onDoubleClick: (L) => _("width", L),
            style: {
              position: "absolute",
              top: 0,
              right: 0,
              bottom: "12px",
              width: "10px",
              cursor: "ew-resize",
              zIndex: 4,
              touchAction: "none",
              display: "flex",
              alignItems: "center",
              justifyContent: "flex-end",
              paddingRight: "2px"
            },
            title: `Resize ${n} width`,
            children: /* @__PURE__ */ e.jsx("span", { className: "sp-resize-pill", "aria-hidden": "true", style: { width: "2px", height: "24px", borderRadius: "999px", background: Y, opacity: 0.45, pointerEvents: "none" } })
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            className: "sp-resize-handle",
            "data-resizing": T === "height" ? "true" : void 0,
            onMouseDown: (L) => B(L, "height"),
            onDoubleClick: (L) => _("height", L),
            style: {
              position: "absolute",
              left: 0,
              right: "12px",
              bottom: 0,
              height: "10px",
              cursor: "ns-resize",
              zIndex: 4,
              touchAction: "none",
              display: "flex",
              alignItems: "flex-end",
              justifyContent: "center",
              paddingBottom: "2px"
            },
            title: `Resize ${n} height`,
            children: /* @__PURE__ */ e.jsx("span", { className: "sp-resize-pill", "aria-hidden": "true", style: { width: "28px", height: "2px", borderRadius: "999px", background: Y, opacity: 0.45, pointerEvents: "none" } })
          }
        ),
        /* @__PURE__ */ e.jsx(
          "div",
          {
            className: "sp-resize-handle",
            "data-resizing": T === "both" ? "true" : void 0,
            onMouseDown: (L) => B(L, "both"),
            onDoubleClick: (L) => _("both", L),
            style: {
              position: "absolute",
              right: 0,
              bottom: 0,
              width: "14px",
              height: "14px",
              cursor: "nwse-resize",
              zIndex: 5,
              touchAction: "none"
            },
            title: `Resize ${n}`,
            children: /* @__PURE__ */ e.jsx(
              "div",
              {
                className: "sp-resize-pill",
                "aria-hidden": "true",
                style: {
                  position: "absolute",
                  right: "4px",
                  bottom: "4px",
                  width: "3px",
                  height: "3px",
                  borderRadius: "999px",
                  background: Y,
                  opacity: 0.55,
                  boxShadow: `-4px 0 0 ${Y}, 0 -4px 0 ${Y}, -4px -4px 0 ${Y}`,
                  pointerEvents: "none"
                }
              }
            )
          }
        )
      ]
    }
  );
}
const cr = /\b[A-Za-z_][A-Za-z0-9_]*\b/g, pr = /^[A-Za-z_][A-Za-z0-9_]*$/, ct = /\[([^\]]+)\]/g, sn = /* @__PURE__ */ new Set(["abs", "round", "ceil", "floor", "max", "min", "int", "float"]), dn = /* @__PURE__ */ new Set(["True", "False", "None", "and", "or", "not", "if", "else", "in", "is"]), Me = {
  type: "line",
  metric: "last",
  showCurrentValue: !0,
  showDelta: !0,
  compact: !1,
  hideColumns: !1,
  placement: "before",
  source: "pivot",
  displayMode: "trend"
};
function ur(t) {
  return String(t || "").replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
}
function _e(t, n = "formula") {
  const i = String(t || "").trim().toLowerCase().replace(/\s+/g, "").replace(/[^a-z0-9_]/g, "") || String(n || "formula").toLowerCase().replace(/[^a-z0-9_]/g, "") || "formula";
  return /^[a-z_]/.test(i) ? i : `f_${i}`;
}
function J(t) {
  return !t || typeof t != "object" ? "" : String(
    t.formulaRef || _e(t.label || "", t.field || "formula") || t.field || ""
  ).trim();
}
function Ue(t) {
  const n = String(t || "").trim().toLowerCase();
  return ["columns", "display", "displayed", "displayed_columns", "rendered", "rendered_columns"].includes(n) ? "columns" : "measures";
}
function Fe(t) {
  return Ue(t) === "columns";
}
const cn = [
  { value: "eq", label: "Equals" },
  { value: "ne", label: "Does not equal" },
  { value: "contains", label: "Contains" },
  { value: "starts_with", label: "Starts with" },
  { value: "ends_with", label: "Ends with" },
  { value: "gt", label: ">" },
  { value: "gte", label: ">=" },
  { value: "lt", label: "<" },
  { value: "lte", label: "<=" },
  { value: "in", label: "In list" },
  { value: "not_in", label: "Not in list" },
  { value: "is_null", label: "Is empty" },
  { value: "is_not_null", label: "Is not empty" }
], qt = /* @__PURE__ */ new Set(["in", "not_in"]), pn = /* @__PURE__ */ new Set(["is_null", "is_not_null"]);
function xr(t) {
  return { field: t && t[0] || "", operator: "eq", value: "", values: [], caseSensitive: !1 };
}
function fr(t, n = 0) {
  return {
    id: `rule-${Date.now().toString(36)}-${n}`,
    label: n === 0 ? "Group A" : `Group ${n + 1}`,
    condition: { op: "AND", clauses: [xr(t)] }
  };
}
function Jt(t, n = null) {
  if (n) {
    const i = He([n])[0] || n;
    return { ...JSON.parse(JSON.stringify(i)), __editingField: i.field, __editingId: i.id };
  }
  const o = st(`category_${Date.now().toString(36)}`);
  return {
    id: o,
    field: dt(o),
    name: "New Category",
    fallbackLabel: "Other",
    order: "creation",
    rules: [fr(t, 0)],
    __isNew: !0
  };
}
function un(t, n) {
  if (!n) return "string";
  const o = Array.isArray(t) ? t.slice(0, 250) : [];
  for (let i = 0; i < o.length; i += 1) {
    const l = o[i];
    if (!l || typeof l != "object") continue;
    const x = l[n];
    if (!(x == null || x === "")) {
      if (typeof x == "number" && Number.isFinite(x)) return "number";
      if (x instanceof Date && !Number.isNaN(x.getTime())) return "date";
      if (typeof x == "string") {
        const f = x.trim();
        if (!f) continue;
        if (Number.isFinite(Number(f))) return "number";
        const j = Date.parse(f);
        return !Number.isNaN(j) && /[-/T:]/.test(f) ? "date" : "string";
      }
    }
  }
  return "string";
}
const at = (t, n, o) => (Array.isArray(n) ? n : []).filter((i) => un(t, i) === o);
function xn(t, n) {
  const i = at(n, t, "date")[0] || t[0] || "", l = st(`${i || "date"}_month`);
  return {
    id: l,
    field: dt(l),
    kind: "date_group",
    name: i ? `${ke(i)} Month` : "Date Month",
    sourceField: i,
    granularity: "month",
    fiscalYearStartMonth: 1,
    fallbackLabel: "No date",
    __isNew: !0
  };
}
function fn(t, n) {
  const i = at(n, t, "number")[0] || t[0] || "", l = st(`${i || "number"}_bins`);
  return {
    id: l,
    field: dt(l),
    kind: "number_group",
    name: i ? `${ke(i)} Bins` : "Number Bins",
    sourceField: i,
    binSize: 10,
    minValue: "",
    maxValue: "",
    precision: 0,
    fallbackLabel: "No value",
    __isNew: !0
  };
}
const Qt = (t) => String(t || "").split(",").map((n) => n.trim()).filter(Boolean), er = (t) => String(t || "").trim().replace(/\s+/g, " ").toLowerCase(), gr = (t) => t && (t.__editingField || t.field) ? t.__editingField || t.field : "";
function gn(t, n) {
  const o = Array.isArray(t) ? t : [], i = gr(n);
  if (!i) return o;
  const l = o.findIndex(
    /** @param {any} [dimension] @returns {any} */
    (x) => x && x.field === i
  );
  return l >= 0 ? o.slice(0, l) : o;
}
function tr(t) {
  const n = [];
  return (t && Array.isArray(t.rules) ? t.rules : []).forEach(
    /** @param {any} [rule] @returns {any} */
    (o) => {
      (o && o.condition && Array.isArray(o.condition.clauses) ? o.condition.clauses : []).forEach(
        /** @param {any} [clause] @returns {any} */
        (l) => {
          l && l.field && n.push(l.field);
        }
      );
    }
  ), Array.from(new Set(n));
}
function yn(t, n) {
  const o = (Array.isArray(t) ? t : []).filter((i) => i && typeof i == "object").filter((i) => !i._isTotal && i._path !== "__grand_total__" && i._path !== "__color_scale_stats__");
  return Zr(o, n || []);
}
function hn(t, n) {
  return !Array.isArray(t) || t.length === 0 || !Array.isArray(n) || n.length === 0 ? !1 : n.every((o) => t.some((i) => i && Object.prototype.hasOwnProperty.call(i, o)));
}
const bn = (t, n) => (n && Array.isArray(n.rules) ? n.rules : []).map(
  /** @param {any} [rule] @returns {any} */
  (o) => ({
    label: o && o.label ? o.label : "Rule",
    count: t.reduce(
      /** @param {any} [matches] @param {any} [row] @returns {any} */
      (i, l) => Gr(l, o.condition) ? i + 1 : i,
      0
    )
  })
), mn = p.lazy(() => import(
  /* webpackChunkName: "pivot-report-editor" */
  "./ReportEditor-hs8kcGya.js"
).then((t) => ({
  default: t.ReportEditor
}))), vn = (t) => /* @__PURE__ */ e.jsx(p.Suspense, { fallback: /* @__PURE__ */ e.jsx("div", { role: "status", style: { padding: "16px" }, children: "Loading report builder…" }), children: /* @__PURE__ */ e.jsx(mn, { ...t }) });
function rr({
  availableFields: t,
  customDimensions: n,
  setCustomDimensions: o,
  data: i,
  theme: l,
  showNotification: x,
  getFieldLabel: f,
  onDeleteField: j
}) {
  const y = p.useMemo(
    () => (t || []).filter(
      /** @param {any} [field] @returns {any} */
      (a) => a && !sr(a)
    ),
    [t]
  ), E = p.useMemo(
    () => He(n || []),
    [n]
  ), [s, b] = p.useState(null), W = p.useMemo(
    () => gn(E, s),
    [s, E]
  ), P = p.useMemo(() => {
    const a = /* @__PURE__ */ new Set(), k = [];
    return y.forEach(
      /** @param {any} [field] @returns {any} */
      (w) => {
        w && !a.has(w) && (a.add(w), k.push(w));
      }
    ), W.forEach(
      /** @param {any} [dimension] @returns {any} */
      (w) => {
        w && w.field && !a.has(w.field) && (a.add(w.field), k.push(w.field));
      }
    ), k;
  }, [W, y]), M = p.useMemo(
    () => {
      const a = at(i, y, "date");
      return a.length > 0 ? a : y;
    },
    [y, i]
  ), z = p.useMemo(
    () => {
      const a = at(i, y, "number");
      return a.length > 0 ? a : y;
    },
    [y, i]
  ), m = p.useMemo(
    () => yn(i, W),
    [W, i]
  ), C = p.useMemo(() => ({
    border: `1px solid ${l.border}`,
    background: l.background,
    color: l.text,
    borderRadius: "8px",
    fontSize: "12px",
    padding: "7px 8px",
    outline: "none",
    minWidth: 0
  }), [l.background, l.border, l.text]), A = p.useCallback((a = "default") => ({
    border: a === "primary" ? `1px solid ${l.primary}` : `1px solid ${l.border}`,
    background: a === "primary" ? l.primary || "#2563EB" : l.hover || "#F8FAFC",
    color: a === "primary" ? "#fff" : l.text,
    borderRadius: "8px",
    fontSize: "11px",
    fontWeight: 700,
    padding: "6px 9px",
    cursor: "pointer",
    display: "inline-flex",
    alignItems: "center",
    gap: "5px"
  }), [l.border, l.hover, l.primary, l.text]);
  p.useEffect(() => {
    if (!s) return;
    const a = (k) => {
      k.key === "Escape" && (k.preventDefault(), b(null));
    };
    return window.addEventListener("keydown", a), () => window.removeEventListener("keydown", a);
  }, [s]);
  const T = p.useCallback((a, k) => {
    b(
      /** @param {any} [current] @returns {any} */
      (w) => {
        if (!w) return w;
        const B = [...w.rules || []];
        return B[a] = typeof k == "function" ? k(B[a]) : k, { ...w, rules: B };
      }
    );
  }, []), N = p.useCallback((a, k, w) => {
    T(
      a,
      /** @param {any} [rule] @returns {any} */
      (B) => {
        const _ = B.condition || { op: "AND", clauses: [] }, Y = [..._.clauses || []];
        return Y[k] = { ...Y[k], ...w }, { ...B, condition: { ..._, clauses: Y } };
      }
    );
  }, [T]), R = p.useCallback(() => {
    const a = He([s])[0];
    if (!a || !a.name) {
      x && x("A grouped field needs a name.", "warning");
      return;
    }
    if (a.kind === "category" && (!a.rules || a.rules.length === 0)) {
      x && x("A category needs at least one valid rule.", "warning");
      return;
    }
    if ((a.kind === "date_group" || a.kind === "number_group") && !a.sourceField) {
      x && x("Choose the source field to group.", "warning");
      return;
    }
    const k = gr(s), w = er(a.name);
    if (E.some(
      /** @param {any} [dimension] @returns {any} */
      (_) => _ && _.field !== k && er(_.name) === w
    )) {
      x && x(`A category named "${a.name}" already exists.`, "warning");
      return;
    }
    if (a.kind === "category") {
      const _ = new Set(P);
      if (tr(a).find(
        /** @param {any} [field] @returns {any} */
        (g) => !_.has(g)
      )) {
        x && x("A category can only use base fields or categories defined before it.", "warning");
        return;
      }
      const L = tr(a);
      if (hn(m, L)) {
        const g = bn(m, a).find(
          /** @param {any} [summary] @returns {any} */
          (F) => F.count === 0
        );
        if (g) {
          x && x(`"${g.label}" does not match any current row. Adjust the condition before applying.`, "warning");
          return;
        }
      }
    }
    if (a.kind === "date_group" && !M.includes(a.sourceField)) {
      x && x("Choose a date field for date grouping.", "warning");
      return;
    }
    if (a.kind === "number_group") {
      if (!z.includes(a.sourceField)) {
        x && x("Choose a numeric field for number grouping.", "warning");
        return;
      }
      if (!Number.isFinite(Number(a.binSize)) || Number(a.binSize) <= 0) {
        x && x("Number bins need a positive bin size.", "warning");
        return;
      }
    }
    o(
      /** @param {any} [previous] @returns {any} */
      (_) => [...He(_ || []).filter(
        /** @param {any} [dimension] @returns {any} */
        (g) => g.id !== a.id && g.field !== a.field && g.field !== k
      ), a]
    ), b(null), x && x(`Applied ${a.name}.`, "success");
  }, [P, M, s, E, z, o, x, m]), O = p.useCallback((a) => {
    const k = He([a])[0];
    k && (o(
      /** @param {any} [previous] @returns {any} */
      (w) => He(w || []).filter(
        /** @param {any} [item] @returns {any} */
        (B) => B.field !== k.field
      )
    ), typeof j == "function" && j(k.field), s && s.field === k.field && b(null), x && x(`Removed ${k.name}.`, "success"));
  }, [s, j, o, x]);
  return /* @__PURE__ */ e.jsxs("div", { style: {
    border: `1px solid ${l.border}`,
    background: l.headerBg || l.surfaceInset || l.background,
    borderRadius: "12px",
    padding: "10px",
    marginBottom: "14px",
    display: "flex",
    flexDirection: "column",
    gap: "10px"
  }, children: [
    /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "8px" }, children: [
      /* @__PURE__ */ e.jsxs("div", { children: [
        /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", fontWeight: 800 }, children: "Custom Categories" }),
        /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: l.textSec, marginTop: "2px" }, children: "Named filter rules that become fields." })
      ] }),
      /* @__PURE__ */ e.jsx(
        "button",
        {
          type: "button",
          onClick: () => b(Jt(P)),
          style: { ...A("primary"), whiteSpace: "nowrap", flexShrink: 0 },
          children: "+ Category"
        }
      )
    ] }),
    /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
      /* @__PURE__ */ e.jsxs(
        "button",
        {
          type: "button",
          onClick: () => b(xn(y, i)),
          disabled: M.length === 0,
          style: { ...A(), opacity: M.length === 0 ? 0.5 : 1, cursor: M.length === 0 ? "not-allowed" : "pointer" },
          title: M.length === 0 ? "No date fields detected" : "Create date buckets",
          children: [
            /* @__PURE__ */ e.jsx($.Group, {}),
            " Date Group"
          ]
        }
      ),
      /* @__PURE__ */ e.jsxs(
        "button",
        {
          type: "button",
          onClick: () => b(fn(y, i)),
          disabled: z.length === 0,
          style: { ...A(), opacity: z.length === 0 ? 0.5 : 1, cursor: z.length === 0 ? "not-allowed" : "pointer" },
          title: z.length === 0 ? "No numeric fields detected" : "Create numeric bins",
          children: [
            /* @__PURE__ */ e.jsx($.NumberFormat, {}),
            " Number Bins"
          ]
        }
      )
    ] }),
    E.length > 0 && /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "6px" }, children: E.map(
      /** @param {any} [dimension] @returns {any} */
      (a) => {
        const k = a.kind || "category", w = k === "date_group" ? `${f(a.sourceField)} by ${a.granularity}` : k === "number_group" ? `${f(a.sourceField)} every ${a.binSize}` : `${a.rules.length} rule${a.rules.length === 1 ? "" : "s"} | fallback: ${a.fallbackLabel}`;
        return /* @__PURE__ */ e.jsxs(
          "div",
          {
            style: {
              border: `1px solid ${l.border}`,
              background: l.background,
              borderRadius: "10px",
              padding: "8px",
              display: "flex",
              alignItems: "center",
              gap: "8px"
            },
            children: [
              k === "number_group" ? /* @__PURE__ */ e.jsx($.NumberFormat, {}) : /* @__PURE__ */ e.jsx($.Branch, {}),
              /* @__PURE__ */ e.jsxs("div", { style: { minWidth: 0, flex: 1 }, children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "12px", fontWeight: 800, color: l.text, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: a.name }),
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec }, children: w })
              ] }),
              /* @__PURE__ */ e.jsxs("button", { type: "button", onClick: () => b(Jt(y, a)), style: A(), children: [
                /* @__PURE__ */ e.jsx($.Edit, {}),
                " Edit"
              ] }),
              /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => O(a), style: { ...A(), color: "#B91C1C" }, children: /* @__PURE__ */ e.jsx($.Delete, {}) })
            ]
          },
          a.field
        );
      }
    ) }),
    s && /* @__PURE__ */ e.jsx(
      "div",
      {
        role: "presentation",
        onMouseDown: (a) => {
          a.target === a.currentTarget && b(null);
        },
        style: {
          position: "fixed",
          inset: 0,
          zIndex: 1e4,
          background: "rgba(15, 23, 42, 0.38)",
          display: "flex",
          alignItems: "center",
          justifyContent: "center",
          padding: "24px"
        },
        children: /* @__PURE__ */ e.jsxs(
          "div",
          {
            role: "dialog",
            "aria-modal": "true",
            "aria-label": s.kind === "date_group" || s.kind === "number_group" ? s.__editingField ? "Edit grouped field" : "Add grouped field" : s.__editingField ? "Edit custom category" : "Add custom category",
            style: {
              width: "min(780px, calc(100vw - 32px))",
              maxHeight: "calc(100vh - 48px)",
              border: `1px solid ${l.primary || "#2563EB"}55`,
              background: l.background,
              color: l.text,
              borderRadius: "16px",
              boxShadow: "0 24px 80px rgba(15, 23, 42, 0.28)",
              overflow: "hidden"
            },
            children: [
              /* @__PURE__ */ e.jsxs("div", { style: {
                padding: "14px 16px",
                borderBottom: `1px solid ${l.border}`,
                background: l.headerBg || l.surfaceInset || l.background,
                display: "flex",
                alignItems: "center",
                justifyContent: "space-between",
                gap: "12px"
              }, children: [
                /* @__PURE__ */ e.jsxs("div", { children: [
                  /* @__PURE__ */ e.jsx("div", { style: { fontSize: "13px", fontWeight: 900, color: l.text }, children: s.kind === "date_group" || s.kind === "number_group" ? s.__editingField ? "Edit Grouped Field" : "Add Grouped Field" : s.__editingField ? "Edit Custom Category" : "Add Custom Category" }),
                  /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: l.textSec, marginTop: "2px" }, children: s.kind === "date_group" ? "Create calendar buckets from a date field." : s.kind === "number_group" ? "Create fixed-width numeric bins from a number field." : "Rules can use base fields and categories defined before this one." })
                ] }),
                /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => b(null), style: { ...A(), padding: "6px 8px" }, "aria-label": "Close category editor", children: /* @__PURE__ */ e.jsx($.Close, {}) })
              ] }),
              /* @__PURE__ */ e.jsxs("div", { style: {
                padding: "14px",
                overflowY: "auto",
                maxHeight: "calc(100vh - 128px)",
                display: "flex",
                flexDirection: "column",
                gap: "10px"
              }, children: [
                /* @__PURE__ */ e.jsxs("div", { style: { display: "grid", gridTemplateColumns: "1fr 120px 150px", gap: "8px" }, children: [
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Category Name",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        value: s.name || "",
                        onChange: (a) => {
                          const k = a.target.value, w = s.id || st(k);
                          b({ ...s, name: k, id: w, field: s.field || dt(w) });
                        },
                        style: C,
                        placeholder: "Example: Priority Segment"
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Else",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        value: s.fallbackLabel || "",
                        onChange: (a) => b({ ...s, fallbackLabel: a.target.value }),
                        style: C,
                        placeholder: "Other"
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Member Order",
                    /* @__PURE__ */ e.jsxs(
                      ne,
                      {
                        size: "sm",
                        "aria-label": "Member Order",
                        value: s.order || "creation",
                        onChange: (a) => b({ ...s, order: a.target.value }),
                        style: { ...C, width: "100%" },
                        children: [
                          /* @__PURE__ */ e.jsx("option", { value: "creation", children: "Creation Order" }),
                          /* @__PURE__ */ e.jsx("option", { value: "alpha", children: "Alphabetical (A→Z)" }),
                          /* @__PURE__ */ e.jsx("option", { value: "alpha_desc", children: "Alphabetical (Z→A)" }),
                          /* @__PURE__ */ e.jsx("option", { value: "numeric", children: "Numeric (0→9)" }),
                          /* @__PURE__ */ e.jsx("option", { value: "numeric_desc", children: "Numeric (9→0)" })
                        ]
                      }
                    )
                  ] })
                ] }),
                s.kind === "date_group" && /* @__PURE__ */ e.jsxs("div", { style: {
                  border: `1px solid ${l.border}`,
                  borderRadius: "10px",
                  padding: "10px",
                  background: l.hover || "#F8FAFC",
                  display: "grid",
                  gridTemplateColumns: "1.4fr 1fr 1fr",
                  gap: "8px"
                }, children: [
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Date Field",
                    /* @__PURE__ */ e.jsx(
                      ne,
                      {
                        size: "sm",
                        "aria-label": "Date Field",
                        value: s.sourceField || "",
                        onChange: (a) => b({
                          ...s,
                          sourceField: a.target.value,
                          name: s.__isNew ? `${f(a.target.value)} ${ke(s.granularity || "month")}` : s.name
                        }),
                        style: { ...C, width: "100%" },
                        children: M.map(
                          /** @param {any} [field] @returns {any} */
                          (a) => /* @__PURE__ */ e.jsx("option", { value: a, children: f(a) }, a)
                        )
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Date Part",
                    /* @__PURE__ */ e.jsx(
                      ne,
                      {
                        size: "sm",
                        "aria-label": "Date Part",
                        value: s.granularity || "month",
                        onChange: (a) => b({ ...s, granularity: a.target.value }),
                        style: { ...C, width: "100%" },
                        children: Array.from(rn).map((a) => /* @__PURE__ */ e.jsx("option", { value: a, children: ke(a) }, a))
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Fiscal Start",
                    /* @__PURE__ */ e.jsx(
                      ne,
                      {
                        size: "sm",
                        "aria-label": "Fiscal Start",
                        value: s.fiscalYearStartMonth || 1,
                        onChange: (a) => b({ ...s, fiscalYearStartMonth: Number(a.target.value) }),
                        style: { ...C, width: "100%" },
                        children: ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"].map((a, k) => /* @__PURE__ */ e.jsx("option", { value: k + 1, children: a }, a))
                      }
                    )
                  ] })
                ] }),
                s.kind === "number_group" && /* @__PURE__ */ e.jsxs("div", { style: {
                  border: `1px solid ${l.border}`,
                  borderRadius: "10px",
                  padding: "10px",
                  background: l.hover || "#F8FAFC",
                  display: "grid",
                  gridTemplateColumns: "1.4fr 0.8fr 0.8fr 0.8fr 0.7fr",
                  gap: "8px"
                }, children: [
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Number Field",
                    /* @__PURE__ */ e.jsx(
                      ne,
                      {
                        size: "sm",
                        "aria-label": "Number Field",
                        value: s.sourceField || "",
                        onChange: (a) => b({
                          ...s,
                          sourceField: a.target.value,
                          name: s.__isNew ? `${f(a.target.value)} Bins` : s.name
                        }),
                        style: { ...C, width: "100%" },
                        children: z.map(
                          /** @param {any} [field] @returns {any} */
                          (a) => /* @__PURE__ */ e.jsx("option", { value: a, children: f(a) }, a)
                        )
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Bin Size",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        type: "number",
                        value: s.binSize === void 0 ? "" : s.binSize,
                        onChange: (a) => b({ ...s, binSize: a.target.value }),
                        style: C
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Min",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        type: "number",
                        value: s.minValue === null || s.minValue === void 0 ? "" : s.minValue,
                        onChange: (a) => b({ ...s, minValue: a.target.value }),
                        style: C
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Max",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        type: "number",
                        value: s.maxValue === null || s.maxValue === void 0 ? "" : s.maxValue,
                        onChange: (a) => b({ ...s, maxValue: a.target.value }),
                        style: C
                      }
                    )
                  ] }),
                  /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", fontSize: "10px", fontWeight: 800, color: l.textSec, textTransform: "uppercase", letterSpacing: "0.4px" }, children: [
                    "Decimals",
                    /* @__PURE__ */ e.jsx(
                      "input",
                      {
                        type: "number",
                        min: "0",
                        max: "8",
                        value: s.precision === null || s.precision === void 0 ? "" : s.precision,
                        onChange: (a) => b({ ...s, precision: a.target.value }),
                        style: C
                      }
                    )
                  ] })
                ] }),
                (!s.kind || s.kind === "category") && (s.rules || []).map(
                  /** @param {any} [rule] @param {any} [ruleIndex] @returns {any} */
                  (a, k) => {
                    const w = a.condition || { op: "AND", clauses: [] }, B = w.clauses || [];
                    return /* @__PURE__ */ e.jsxs("div", { style: {
                      border: `1px solid ${l.border}`,
                      borderRadius: "10px",
                      padding: "8px",
                      background: l.hover || "#F8FAFC",
                      display: "flex",
                      flexDirection: "column",
                      gap: "8px"
                    }, children: [
                      /* @__PURE__ */ e.jsxs("div", { style: { display: "grid", gridTemplateColumns: "1fr 78px 28px", gap: "8px", alignItems: "center" }, children: [
                        /* @__PURE__ */ e.jsx(
                          "input",
                          {
                            value: a.label || "",
                            onChange: (_) => T(k, { ...a, label: _.target.value }),
                            style: C,
                            placeholder: "Category value"
                          }
                        ),
                        /* @__PURE__ */ e.jsxs(
                          ne,
                          {
                            size: "sm",
                            "aria-label": "Rule condition combiner",
                            value: w.op || "AND",
                            onChange: (_) => T(k, { ...a, condition: { ...w, op: _.target.value } }),
                            style: C,
                            children: [
                              /* @__PURE__ */ e.jsx("option", { value: "AND", children: "AND" }),
                              /* @__PURE__ */ e.jsx("option", { value: "OR", children: "OR" })
                            ]
                          }
                        ),
                        /* @__PURE__ */ e.jsx(
                          "button",
                          {
                            type: "button",
                            onClick: () => b({ ...s, rules: (s.rules || []).filter(
                              /** @param {any} [_] @param {any} [index] @returns {any} */
                              (_, Y) => Y !== k
                            ) }),
                            style: { ...A(), padding: "6px", justifyContent: "center", color: "#B91C1C" },
                            title: "Remove rule",
                            children: /* @__PURE__ */ e.jsx($.Close, {})
                          }
                        )
                      ] }),
                      B.map(
                        /** @param {any} [clause] @param {any} [clauseIndex] @returns {any} */
                        (_, Y) => {
                          const L = pn.has(_.operator), g = qt.has(_.operator);
                          return /* @__PURE__ */ e.jsxs("div", { style: { display: "grid", gridTemplateColumns: L ? "1fr 130px 28px" : "1fr 130px 1fr 28px", gap: "6px", alignItems: "center" }, children: [
                            /* @__PURE__ */ e.jsx(
                              ne,
                              {
                                size: "sm",
                                "aria-label": "Clause field",
                                value: _.field || "",
                                onChange: (F) => N(k, Y, { field: F.target.value }),
                                style: { ...C, width: "100%" },
                                children: P.map(
                                  /** @param {any} [field] @returns {any} */
                                  (F) => /* @__PURE__ */ e.jsx("option", { value: F, children: f(F) }, F)
                                )
                              }
                            ),
                            /* @__PURE__ */ e.jsx(
                              ne,
                              {
                                size: "sm",
                                "aria-label": "Clause operator",
                                value: _.operator || "eq",
                                onChange: (F) => {
                                  const V = F.target.value;
                                  N(k, Y, {
                                    operator: V,
                                    values: qt.has(V) ? _.values && _.values.length ? _.values : Qt(_.value) : _.values
                                  });
                                },
                                style: { ...C, width: "100%" },
                                children: cn.map((F) => /* @__PURE__ */ e.jsx("option", { value: F.value, children: F.label }, F.value))
                              }
                            ),
                            !L && /* @__PURE__ */ e.jsx(
                              "input",
                              {
                                value: g ? (_.values || []).join(", ") : _.value || "",
                                onChange: (F) => N(k, Y, g ? { values: Qt(F.target.value), value: F.target.value } : { value: F.target.value }),
                                style: C,
                                placeholder: g ? "A, B, C" : "Value"
                              }
                            ),
                            /* @__PURE__ */ e.jsx(
                              "button",
                              {
                                type: "button",
                                onClick: () => T(k, {
                                  ...a,
                                  condition: {
                                    ...w,
                                    clauses: B.filter(
                                      /** @param {any} [_] @param {any} [index] @returns {any} */
                                      (F, V) => V !== Y
                                    )
                                  }
                                }),
                                style: { ...A(), padding: "6px", justifyContent: "center", color: "#B91C1C" },
                                title: "Remove condition",
                                children: /* @__PURE__ */ e.jsx($.Close, {})
                              }
                            )
                          ] }, `${a.id || k}:${Y}`);
                        }
                      ),
                      /* @__PURE__ */ e.jsx(
                        "button",
                        {
                          type: "button",
                          onClick: () => T(k, {
                            ...a,
                            condition: {
                              ...w,
                              clauses: [...B, xr(P)]
                            }
                          }),
                          style: { ...A(), alignSelf: "flex-start" },
                          children: "+ Condition"
                        }
                      )
                    ] }, a.id || k);
                  }
                ),
                (!s.kind || s.kind === "category") && /* @__PURE__ */ e.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: () => b({
                      ...s,
                      rules: [...s.rules || [], fr(P, (s.rules || []).length)]
                    }),
                    style: { ...A(), alignSelf: "flex-start" },
                    children: "+ Rule"
                  }
                ),
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", justifyContent: "flex-end", gap: "8px" }, children: [
                  /* @__PURE__ */ e.jsx("button", { type: "button", onClick: () => b(null), style: A(), children: "Cancel" }),
                  /* @__PURE__ */ e.jsx("button", { type: "button", onClick: R, style: A("primary"), children: s.kind === "date_group" || s.kind === "number_group" ? "Apply Group" : "Apply Category" })
                ] })
              ] })
            ]
          }
        )
      }
    )
  ] });
}
function yr(t) {
  const n = [], o = /* @__PURE__ */ new Set();
  return String(t || "").replace(ct, (i, l) => {
    const x = String(l || "").trim();
    return x && !o.has(x) && (n.push(x), o.add(x)), "";
  }), n;
}
function nr(t, n = []) {
  const o = String(t || ""), i = [], l = /* @__PURE__ */ new Set(), x = (y) => {
    const E = String(y || "").trim();
    !E || l.has(E) || (i.push(E), l.add(E));
  };
  yr(o).forEach(x);
  let f = o.replace(ct, " ");
  return (Array.isArray(n) ? n : Array.from(n || [])).map((y) => String(y || "").trim()).filter((y) => y && !pr.test(y)).sort((y, E) => E.length - y.length).forEach(
    /** @param {any} [reference] @returns {any} */
    (y) => {
      const E = new RegExp(`(^|[^A-Za-z0-9_])${ur(y)}(?=$|[^A-Za-z0-9_])`, "g");
      f = f.replace(
        E,
        /** @param {any} [match] @param {any} [prefix] @returns {any} */
        (s, b) => (x(y), `${b} `)
      );
    }
  ), f.replace(
    cr,
    /** @param {any} [token] @param {any} [offset] @returns {any} */
    (y, E) => {
      const s = f.slice(E + y.length).trimStart();
      return dn.has(y) || sn.has(y) && s.startsWith("(") || x(y), y;
    }
  ), i;
}
function se(t) {
  const n = String(t || "").trim();
  return n ? `[${n}]` : "";
}
function Ee(t) {
  const n = String(t || "").trim();
  return n ? pr.test(n) ? n : `[${n}]` : "";
}
function Sn(t, n, o = "formula") {
  const i = _e(t, o), l = new Set(
    (Array.isArray(n) ? n : []).map((j) => j ? j.agg === "formula" ? J(j) : j.field : null).filter(Boolean).map((j) => String(j).toLowerCase())
  );
  if (!l.has(i)) return i;
  let x = 2, f = `${i}${x}`;
  for (; l.has(f); )
    x += 1, f = `${i}${x}`;
  return f;
}
function jn(t, n, o) {
  if (!t || !n || n === o) return t;
  const i = Ee(o), l = [];
  let f = String(t).replace(ct, (j, y) => String(y || "").trim() === n ? i : (l.push(j), `@@${l.length - 1}@@`)).replace(new RegExp(`\\b${ur(n)}\\b`, "g"), i);
  return l.forEach((j, y) => {
    f = f.replace(`@@${y}@@`, j);
  }), f;
}
function Rt(t, n, o) {
  t(
    /** @param {any} [prev] @returns {any} */
    (i) => {
      const l = [...i];
      return l[n] ? (l[n] = o(l[n]), l) : i;
    }
  );
}
function lr(t) {
  return !t || typeof t.closest != "function" ? !1 : !!t.closest('button, input, select, textarea, [contenteditable="true"]');
}
function kn(t) {
  if (!t || typeof t != "object") return "";
  const n = t.field === void 0 || t.field === null ? "" : String(t.field), o = t.agg === void 0 || t.agg === null ? "" : String(t.agg);
  return `${n}::${o}`;
}
function At(t) {
  const n = ln(t);
  return n ? {
    ...Me,
    ...n,
    header: n.header || "",
    color: n.color || "",
    positiveColor: n.positiveColor || "",
    negativeColor: n.negativeColor || ""
  } : null;
}
function wn(t) {
  const n = {
    ...Me,
    ...t || {}
  }, o = {
    type: n.type || Me.type,
    metric: n.metric || Me.metric,
    showCurrentValue: n.showCurrentValue !== !1,
    showDelta: n.showDelta !== !1,
    compact: !!n.compact,
    hideColumns: !!n.hideColumns,
    placement: "before",
    source: n.source === "field" ? "field" : "pivot",
    displayMode: n.displayMode === "value" ? "value" : "trend"
  };
  return ["header", "color", "positiveColor", "negativeColor"].forEach((i) => {
    const l = typeof n[i] == "string" ? n[i].trim() : "";
    l && (o[i] = l);
  }), Number.isFinite(Number(n.areaOpacity)) && (o.areaOpacity = Math.max(0.02, Math.min(0.45, Number(n.areaOpacity)))), o;
}
function hr(t, n = []) {
  const o = String(t && t.agg || "").trim().toLowerCase(), i = Array.isArray(n) && n.length > 0, l = o === "array_agg", x = o !== "array_agg" && i;
  return {
    canUseFieldSeries: l,
    canUsePivotSeries: x,
    canUseAny: l || x,
    defaultSource: l ? "field" : x ? "pivot" : null
  };
}
function $t(t, n) {
  return !n || !n.canUseAny ? !1 : t === "field" ? n.canUseFieldSeries : n.canUsePivotSeries;
}
function br(t, n) {
  const o = wn(t);
  return !n || !n.canUseAny ? null : $t(o.source, n) ? o : {
    ...o,
    source: n.defaultSource
  };
}
function Dt(t) {
  if (!Array.isArray(t) || t.length === 0) return "";
  const n = t.map((o) => o && Ee(o.field)).filter(Boolean);
  return n.length === 0 ? "" : n.length === 1 ? `${n[0]} * 100` : `${n[0]} - ${n[1]}`;
}
function ir(t) {
  const n = (Array.isArray(t) ? t : []).map((o) => o && o.id).filter(Boolean);
  return n.length === 0 ? "" : n.length === 1 ? `${se(n[0])} * 100` : `${se(n[0])} - ${se(n[1])}`;
}
function Cn(t) {
  const n = new Set(
    (Array.isArray(t) ? t : []).map((i) => i && i.field).filter(Boolean)
  );
  let o = 1;
  for (; n.has(`formula_${o}`); ) o += 1;
  return `formula_${o}`;
}
function Rn(t, n, o = null, i = null, l = "measures", x = [], f = []) {
  const j = String(t || "").trim(), y = Fe(l);
  if (!j)
    return {
      tone: "warning",
      text: y ? "Enter a formula using bracketed rendered columns. Example: [Cash Equity_day_pnl_sum] - [ETF_day_pnl_sum]" : "Enter a formula using value fields. Example: sales - [day pnl]"
    };
  let E = 0;
  for (const R of j)
    if (R === "(" && (E += 1), R === ")" && (E -= 1), E < 0)
      return { tone: "warning", text: "Parentheses are unbalanced." };
  if (E !== 0)
    return { tone: "warning", text: "Parentheses are unbalanced." };
  if (y) {
    const R = Array.isArray(x) ? x : [], O = new Set(
      R.map(
        /** @param {any} [option] @returns {any} */
        (B) => B && B.id
      ).filter(Boolean)
    ), a = yr(j);
    if (a.length === 0)
      return {
        tone: "warning",
        text: "Insert at least one rendered column reference like [column_id]."
      };
    const k = j.replace(ct, ""), w = Array.from(new Set(k.match(cr) || []));
    if (w.length > 0)
      return {
        tone: "warning",
        text: `Rendered columns must use brackets: ${w.join(", ")}`
      };
    if (O.size > 0) {
      const B = a.filter(
        /** @param {any} [columnId] @returns {any} */
        (_) => !O.has(_)
      );
      if (B.length > 0)
        return {
          tone: "warning",
          text: `Unknown rendered columns: ${B.join(", ")}`
        };
    }
    return o && a.includes(o) ? {
      tone: "warning",
      text: "A displayed-column formula cannot reference its own output column."
    } : {
      tone: "success",
      text: `Using rendered columns: ${a.join(", ")}`
    };
  }
  const s = Array.isArray(n) ? n.filter((R) => R && R.field) : [];
  if (s.length === 0)
    return {
      tone: "warning",
      text: "Add at least one value or formula reference before creating formulas."
    };
  const b = s.filter(
    /** @param {any} [config] @returns {any} */
    (R) => R.agg === "formula"
  ), W = /* @__PURE__ */ new Map();
  b.forEach(
    /** @param {any} [config] @returns {any} */
    (R) => {
      const O = R.field === o ? _e(i || J(R), R.field) : J(R);
      O && (W.set(O, O), W.set(O.toLowerCase(), O));
    }
  );
  const P = s.filter(
    /** @param {any} [config] @returns {any} */
    (R) => R.agg !== "formula"
  ).map(
    /** @param {any} [config] @returns {any} */
    (R) => R.field
  ).filter(Boolean), M = new Set(P), z = /* @__PURE__ */ new Set([...P, ...b.map(
    /** @param {any} [config] @returns {any} */
    (R) => R.field === o ? _e(i || J(R), R.field) : J(R)
  ).filter(Boolean), ...Array.isArray(f) ? f : []]), m = Array.from(z), C = nr(j, m), A = C.map(
    /** @param {any} [token] @returns {any} */
    (R) => W.get(R) || W.get(R.toLowerCase()) || R
  ), T = A.filter(
    /** @param {any} [token] @returns {any} */
    (R) => !z.has(R) && !M.has(R)
  );
  if (T.length > 0)
    return {
      tone: "warning",
      text: `Unknown fields: ${T.join(", ")}`
    };
  const N = o ? _e(i || o, o) : null;
  if (o && N && s.some(
    /** @param {any} [config] @returns {any} */
    (O) => {
      if (!O || O.field === o) return !1;
      const a = O.agg === "formula" ? J(O) : O.field;
      return String(a || "").toLowerCase() === N.toLowerCase();
    }
  ))
    return {
      tone: "warning",
      text: `Reference key "${N}" is already in use.`
    };
  if (N && A.includes(N))
    return {
      tone: "warning",
      text: "A formula cannot reference itself."
    };
  if (o && N) {
    const R = {};
    b.forEach(
      /** @param {any} [config] @returns {any} */
      (w) => {
        const B = w.field === o ? N : J(w), _ = w.field === o ? j : String(w.formula || ""), Y = nr(_, m).map(
          /** @param {any} [token] @returns {any} */
          (L) => W.get(L) || W.get(L.toLowerCase()) || L
        ).filter(
          /** @param {any} [token] @returns {any} */
          (L) => L !== B && b.some(
            /** @param {any} [candidate] @returns {any} */
            (g) => J(g) === L || g.field === o && N === L
          )
        );
        R[B] = Y;
      }
    );
    const O = /* @__PURE__ */ new Set(), a = /* @__PURE__ */ new Set(), k = (w) => {
      if (O.has(w)) return !0;
      if (a.has(w)) return !1;
      O.add(w);
      const B = R[w] || [];
      for (const _ of B)
        if (k(_)) return !0;
      return O.delete(w), a.add(w), !1;
    };
    if (k(N))
      return {
        tone: "warning",
        text: "Circular formula reference detected."
      };
  }
  return C.length === 0 ? {
    tone: "warning",
    text: "Insert at least one measure or formula reference."
  } : {
    tone: "success",
    text: `Using ${A.join(", ")}`
  };
}
function An(t) {
  if (!Array.isArray(t) || t.length === 0) return [];
  const n = t.map((o) => o && Ee(o.field)).filter(Boolean);
  return n.length === 0 ? [] : n.length === 1 ? [{ label: "Scale x100", value: `${n[0]} * 100` }] : [
    { label: "Difference", value: `${n[0]} - ${n[1]}` },
    { label: "Ratio %", value: `(${n[0]} / ${n[1]}) * 100` },
    { label: "Margin %", value: `((${n[0]} - ${n[1]}) / ${n[0]}) * 100` }
  ];
}
function Dn(t) {
  const n = (Array.isArray(t) ? t : []).map((o) => o && o.id).filter(Boolean);
  return n.length === 0 ? [] : n.length === 1 ? [{ label: "Scale x100", value: `${se(n[0])} * 100` }] : [
    { label: "Difference", value: `${se(n[0])} - ${se(n[1])}` },
    { label: "Ratio %", value: `(${se(n[0])} / ${se(n[1])}) * 100` },
    { label: "Spread %", value: `((${se(n[0])} - ${se(n[1])}) / ${se(n[0])}) * 100` }
  ];
}
function $n(t, n) {
  const o = {
    muted: {
      text: t.textSec,
      border: t.border,
      background: t.headerSubtleBg || t.background
    },
    success: {
      text: t.primary,
      border: `${t.primary}33`,
      background: `${t.primary}10`
    },
    warning: {
      text: "#B45309",
      border: "#F59E0B55",
      background: "#F59E0B12"
    }
  };
  return o[n] || o.muted;
}
function zn({ item: t, idx: n, setValConfigs: o, theme: i, colFields: l = [], onClose: x }) {
  const f = p.useMemo(
    () => At(t && t.sparkline) || { ...Me },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [t && t.sparkline]
  ), j = p.useMemo(
    () => hr(t, l),
    [l, t]
  ), y = p.useMemo(() => {
    const m = [];
    return j.canUsePivotSeries && m.push({ value: "pivot", label: "Linked pivot" }), j.canUseFieldSeries && m.push({ value: "field", label: "Series field" }), m;
  }, [j]), E = $t(f.source || "pivot", j) ? f.source || "pivot" : j.defaultSource, s = p.useCallback((m) => {
    Rt(
      o,
      n,
      /** @param {any} [current] @returns {any} */
      (C) => {
        const A = At(C.sparkline) || { ...Me }, T = br({ ...A, ...m }, j);
        return T ? {
          ...C,
          sparkline: T
        } : C;
      }
    );
  }, [j, n, o]), b = p.useCallback((m) => m.stopPropagation(), []), W = [
    { value: "line", label: "Line" },
    { value: "area", label: "Area" },
    { value: "column", label: "Column" },
    { value: "bar", label: "Bar" }
  ], P = {
    background: i.background,
    border: `1px solid ${i.border}`,
    borderRadius: "5px",
    color: i.text,
    fontSize: "11px",
    padding: "4px 7px",
    outline: "none",
    width: "100%",
    boxSizing: "border-box"
  }, M = {
    fontSize: "10px",
    fontWeight: 700,
    letterSpacing: "0.06em",
    color: i.textSec,
    textTransform: "uppercase",
    marginBottom: "6px",
    display: "block"
  }, z = {
    marginBottom: "14px"
  };
  return /* @__PURE__ */ e.jsx(
    "div",
    {
      style: { position: "fixed", inset: 0, background: "rgba(0,0,0,0.45)", zIndex: 9999, display: "flex", alignItems: "center", justifyContent: "center" },
      onMouseDown: b,
      onClick: x,
      children: /* @__PURE__ */ e.jsxs(
        "div",
        {
          onClick: b,
          style: {
            background: i.background,
            border: `1px solid ${i.border}`,
            borderRadius: "12px",
            boxShadow: "0 8px 32px rgba(0,0,0,0.22)",
            width: "320px",
            maxHeight: "80vh",
            overflow: "auto",
            padding: "18px 20px 16px",
            fontFamily: "'Inter', ui-sans-serif, system-ui, sans-serif"
          },
          children: [
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", marginBottom: "16px" }, children: [
              /* @__PURE__ */ e.jsx("span", { style: { fontSize: "13px", fontWeight: 700, color: i.text }, children: "Sparkline Column" }),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: x,
                  style: { background: "none", border: "none", cursor: "pointer", color: i.textSec, fontSize: "18px", lineHeight: 1, padding: "2px 4px" },
                  children: "×"
                }
              )
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Data source" }),
              y.length > 0 ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
                /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "4px" }, children: y.map(
                  /** @param {any} p0 @returns {any} */
                  ({ value: m, label: C }) => /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: () => s({ source: m }),
                      style: {
                        flex: 1,
                        padding: "4px 0",
                        fontSize: "11px",
                        fontWeight: 600,
                        borderRadius: "6px",
                        cursor: "pointer",
                        border: `1px solid ${E === m ? i.primary : i.border}`,
                        background: E === m ? `${i.primary}18` : i.headerSubtleBg || i.background,
                        color: E === m ? i.primary : i.textSec
                      },
                      children: C
                    },
                    m
                  )
                ) }),
                /* @__PURE__ */ e.jsx("div", { style: { marginTop: "5px", fontSize: "10px", color: i.textSec, lineHeight: 1.4 }, children: E === "pivot" ? "Trend values are collected across the pivot columns. Source value cells stay numeric unless hidden." : "Each cell already contains the full data series for its row." })
              ] }) : /* @__PURE__ */ e.jsx(
                "div",
                {
                  "data-value-sparkline-unavailable": "true",
                  style: {
                    padding: "7px 8px",
                    borderRadius: "6px",
                    border: `1px solid ${i.warning || "#F59E0B"}55`,
                    background: `${i.warning || "#F59E0B"}12`,
                    color: i.text,
                    fontSize: "10px",
                    lineHeight: 1.45
                  },
                  children: "Add a column field for linked trends, or use the Series aggregation for field data."
                }
              )
            ] }),
            E === "field" && /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Cell display" }),
              /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "4px" }, children: [
                { value: "trend", label: "Trendline" },
                { value: "value", label: "Value" }
              ].map(({ value: m, label: C }) => /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => s({ displayMode: m }),
                  style: {
                    flex: 1,
                    padding: "4px 0",
                    fontSize: "11px",
                    fontWeight: 600,
                    borderRadius: "6px",
                    cursor: "pointer",
                    border: `1px solid ${(f.displayMode || "trend") === m ? i.primary : i.border}`,
                    background: (f.displayMode || "trend") === m ? `${i.primary}18` : i.headerSubtleBg || i.background,
                    color: (f.displayMode || "trend") === m ? i.primary : i.textSec
                  },
                  children: C
                },
                m
              )) }),
              /* @__PURE__ */ e.jsx("div", { style: { marginTop: "5px", fontSize: "10px", color: i.textSec, lineHeight: 1.4 }, children: (f.displayMode || "trend") === "value" ? "Show the selected summary metric from the series." : "Draw the series in the cell." })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Chart type" }),
              /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "4px" }, children: W.map(({ value: m, label: C }) => /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => s({ type: m }),
                  style: {
                    flex: 1,
                    padding: "4px 0",
                    fontSize: "11px",
                    fontWeight: 600,
                    borderRadius: "6px",
                    cursor: "pointer",
                    border: `1px solid ${f.type === m ? i.primary : i.border}`,
                    background: f.type === m ? `${i.primary}18` : i.headerSubtleBg || i.background,
                    color: f.type === m ? i.primary : i.textSec
                  },
                  children: C
                },
                m
              )) })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Summary metric" }),
              /* @__PURE__ */ e.jsxs(
                ne,
                {
                  size: "sm",
                  "aria-label": "Summary metric",
                  value: f.metric,
                  onChange: (m) => s({ metric: m.target.value }),
                  style: { ...P, cursor: "pointer", width: "100%" },
                  children: [
                    /* @__PURE__ */ e.jsx("option", { value: "last", children: "Last value" }),
                    /* @__PURE__ */ e.jsx("option", { value: "first", children: "First value" }),
                    /* @__PURE__ */ e.jsx("option", { value: "min", children: "Minimum" }),
                    /* @__PURE__ */ e.jsx("option", { value: "max", children: "Maximum" }),
                    /* @__PURE__ */ e.jsx("option", { value: "avg", children: "Average" }),
                    /* @__PURE__ */ e.jsx("option", { value: "sum", children: "Sum" }),
                    /* @__PURE__ */ e.jsx("option", { value: "delta", children: "Delta (last − first)" })
                  ]
                }
              )
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Display" }),
              /* @__PURE__ */ e.jsx("div", { style: { display: "grid", gridTemplateColumns: "1fr 1fr", gap: "6px" }, children: [
                { key: "showCurrentValue", label: "Value label" },
                { key: "showDelta", label: "Delta label" },
                { key: "compact", label: "Compact cell" },
                { key: "hideColumns", label: "Hide source values" }
              ].map(({ key: m, label: C }) => /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", alignItems: "center", gap: "5px", fontSize: "11px", color: i.text, cursor: "pointer", userSelect: "none" }, children: [
                /* @__PURE__ */ e.jsx(
                  "input",
                  {
                    type: "checkbox",
                    checked: !!f[m],
                    onChange: (A) => s({ [m]: A.target.checked }),
                    style: { accentColor: i.primary, width: "13px", height: "13px", cursor: "pointer" }
                  }
                ),
                C
              ] }, m)) }),
              f.hideColumns && /* @__PURE__ */ e.jsx("div", { style: { marginTop: "6px", fontSize: "10px", color: i.textSec, background: `${i.primary}10`, border: `1px solid ${i.primary}30`, borderRadius: "6px", padding: "5px 8px", lineHeight: 1.4 }, children: "Source value columns are hidden; the trend column remains." }),
              !f.hideColumns && E === "pivot" && /* @__PURE__ */ e.jsx("div", { style: { marginTop: "6px", fontSize: "10px", color: i.textSec, background: i.headerSubtleBg || i.background, border: `1px solid ${i.border}`, borderRadius: "6px", padding: "5px 8px", lineHeight: 1.4 }, children: "Source value columns stay numeric; the trend column is added beside them." })
            ] }),
            E === "pivot" && /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Position" }),
              /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: i.textSec, lineHeight: 1.4, background: i.headerSubtleBg || i.background, border: `1px solid ${i.border}`, borderRadius: "6px", padding: "6px 8px" }, children: "Trend columns are placed before the matching value columns." })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Colors" }),
              /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column", gap: "6px" }, children: [
                { key: "color", label: "Line / fill color", always: !0 },
                { key: "positiveColor", label: "Positive bar color", always: !1 },
                { key: "negativeColor", label: "Negative bar color", always: !1 }
              ].filter(({ always: m }) => m || f.type === "column" || f.type === "bar").map(({ key: m, label: C }) => /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: i.textSec, marginBottom: "3px", display: "block" }, children: C }),
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "5px", alignItems: "center" }, children: [
                  /* @__PURE__ */ e.jsx(
                    "input",
                    {
                      type: "color",
                      value: f[m] || (m === "negativeColor" ? "#B91C1C" : m === "positiveColor" ? "#2F855A" : "#2563EB"),
                      onChange: (A) => s({ [m]: A.target.value }),
                      style: { width: "28px", height: "26px", padding: "1px 2px", border: `1px solid ${i.border}`, borderRadius: "4px", cursor: "pointer", background: "none" }
                    }
                  ),
                  /* @__PURE__ */ e.jsx(
                    "input",
                    {
                      type: "text",
                      value: f[m] || "",
                      onChange: (A) => s({ [m]: A.target.value }),
                      placeholder: "Auto",
                      style: { ...P, flex: 1 }
                    }
                  ),
                  f[m] && /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: () => s({ [m]: "" }),
                      style: { background: "none", border: "none", cursor: "pointer", color: i.textSec, fontSize: "14px", lineHeight: 1, padding: "2px" },
                      title: "Reset to auto",
                      children: "×"
                    }
                  )
                ] })
              ] }, m)) })
            ] }),
            f.type === "area" && /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Area fill opacity" }),
              /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px" }, children: [
                /* @__PURE__ */ e.jsx(
                  "input",
                  {
                    type: "range",
                    min: "0.02",
                    max: "0.45",
                    step: "0.01",
                    value: f.areaOpacity != null ? f.areaOpacity : 0.14,
                    onChange: (m) => s({ areaOpacity: Number(m.target.value) }),
                    style: { flex: 1, accentColor: i.primary }
                  }
                ),
                /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "11px", color: i.textSec, minWidth: "32px", textAlign: "right" }, children: [
                  Math.round((f.areaOpacity != null ? f.areaOpacity : 0.14) * 100),
                  "%"
                ] })
              ] })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: z, children: [
              /* @__PURE__ */ e.jsx("span", { style: M, children: "Column header label" }),
              /* @__PURE__ */ e.jsx(
                "input",
                {
                  type: "text",
                  value: f.header || "",
                  onChange: (m) => s({ header: m.target.value }),
                  placeholder: "Auto (e.g. Sales Trend)",
                  style: P
                }
              )
            ] }),
            /* @__PURE__ */ e.jsx("div", { style: { display: "flex", justifyContent: "flex-end" }, children: /* @__PURE__ */ e.jsx(
              "button",
              {
                type: "button",
                onClick: x,
                style: {
                  background: i.primary,
                  color: "#fff",
                  border: "none",
                  borderRadius: "7px",
                  padding: "6px 18px",
                  fontSize: "12px",
                  fontWeight: 700,
                  cursor: "pointer"
                },
                children: "Done"
              }
            ) })
          ]
        }
      )
    }
  );
}
function mr({ item: t, idx: n, setValConfigs: o, theme: i, colFields: l = [], fixedSparklineValueKeySet: x = /* @__PURE__ */ new Set(), showNotification: f }) {
  const [j, y] = p.useState(!1), E = At(t && t.sparkline), s = kn(t), b = !!(s && x && x.has(s)), W = p.useMemo(
    () => hr(t, l),
    [l, t]
  ), P = !!E, M = !!(E && $t(E.source || "pivot", W)), z = p.useCallback((T) => T.stopPropagation(), []), m = p.useCallback(() => {
    let T = !1;
    return Rt(
      o,
      n,
      /** @param {any} [current] @returns {any} */
      (N) => {
        const R = br(
          N.sparkline || Me,
          W
        );
        return R ? (T = !0, { ...N, sparkline: R }) : N;
      }
    ), T;
  }, [W, n, o]), C = p.useCallback((T) => {
    if (T.stopPropagation(), P) {
      if (b) {
        f && f("This trend is defined by the app. You can adjust its settings, but not remove it here.", "info");
        return;
      }
      Rt(
        o,
        n,
        /** @param {any} [current] @returns {any} */
        (N) => ({ ...N, sparkline: !1 })
      ), f && f("Removed trend column.", "info");
    } else W.canUseAny && m() ? (y(!0), f && f("Trend column enabled.", "success")) : f && f("Trend needs a column field, or a Series aggregation for field data.", "warning");
  }, [W.canUseAny, P, m, n, b, o, f]), A = p.useCallback((T) => {
    if (T.stopPropagation(), !W.canUseAny) {
      f && f("Trend settings are not available for this value selection.", "warning");
      return;
    }
    m(), y(!0);
  }, [W.canUseAny, m, f]);
  return P ? /* @__PURE__ */ e.jsxs(
    "div",
    {
      "data-value-sparkline-controls": "true",
      "data-value-sparkline-available": W.canUseAny ? "true" : "false",
      "data-value-sparkline-enabled": M ? "true" : "false",
      onMouseDown: z,
      onClick: z,
      style: { marginTop: "6px", paddingTop: "6px", borderTop: `1px solid ${i.border}`, width: "100%", display: "flex", alignItems: "center", gap: "6px" },
      children: [
        /* @__PURE__ */ e.jsx(
          "button",
          {
            type: "button",
            "data-value-sparkline-settings": "true",
            onClick: A,
            style: {
              border: `1px solid ${i.border}`,
              background: i.headerSubtleBg || i.background,
              color: i.textSec,
              borderRadius: "6px",
              cursor: "pointer",
              padding: "3px 8px",
              fontSize: "10px",
              lineHeight: "16px",
              fontWeight: 600,
              flexShrink: 0
            },
            title: "Configure sparkline",
            children: "Settings"
          }
        ),
        b && /* @__PURE__ */ e.jsx(
          "span",
          {
            "data-value-sparkline-fixed": "true",
            style: { fontSize: "10px", color: i.textSec, flexShrink: 0 },
            title: "This trend is defined by the app",
            children: "App trend"
          }
        ),
        !b && /* @__PURE__ */ e.jsx(
          "button",
          {
            type: "button",
            "data-value-sparkline-toggle": "true",
            onClick: C,
            style: {
              border: `1px solid ${i.border}`,
              background: i.background,
              color: i.textSec,
              borderRadius: "6px",
              cursor: "pointer",
              padding: "3px 8px",
              fontSize: "10px",
              lineHeight: "16px",
              fontWeight: 600,
              flexShrink: 0
            },
            title: "Remove trend",
            children: "Remove Trend"
          }
        ),
        M && !j && /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: i.primary, flex: 1, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: [
          (t.sparkline && t.sparkline.source) === "field" ? `series ${(t.sparkline && t.sparkline.displayMode) === "value" ? "value" : "trend"}` : "linked pivot",
          " | ",
          ["line", "area", "column", "bar"].includes(t.sparkline && t.sparkline.type) ? t.sparkline.type : "line",
          " | ",
          t.sparkline && t.sparkline.metric || "last"
        ] }),
        j && /* @__PURE__ */ e.jsx(
          zn,
          {
            item: t,
            idx: n,
            setValConfigs: o,
            theme: i,
            colFields: l,
            onClose: () => y(!1)
          }
        )
      ]
    }
  ) : null;
}
function or({ item: t, idx: n, selected: o, onSelect: i, onRemove: l, setValConfigs: x, theme: f, styles: j, dropLine: y, zoneId: E, valueSelectStyle: s, colFields: b = [], fixedSparklineValueKeySet: W = /* @__PURE__ */ new Set(), showNotification: P, serverError: M = null }) {
  const z = o ? `${f.primary}77` : M ? "#F59E0B88" : f.border, m = o ? f.headerBg || `${f.primary}0f` : f.background || "transparent", C = String(t.formula || "").trim() || "Empty formula";
  return /* @__PURE__ */ e.jsxs(
    "div",
    {
      onClick: () => i(t.field),
      style: {
        ...j.chip,
        border: `1px solid ${z}`,
        background: m,
        borderLeft: o ? `3px solid ${f.primary}` : "3px solid transparent",
        boxShadow: "none",
        cursor: "pointer",
        flexWrap: "wrap",
        alignItems: "flex-start"
      },
      title: "Select formula",
      children: [
        y && y.zone === E && y.idx === n && /* @__PURE__ */ e.jsx("div", { className: "sp-drop-line", style: { ...j.dropLine, top: -2 } }),
        /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", minWidth: 0, flex: 1 }, children: [
          /* @__PURE__ */ e.jsx($.DragIndicator, {}),
          /* @__PURE__ */ e.jsx("span", { style: {
            fontSize: "10px",
            fontWeight: 700,
            color: f.primary,
            background: `${f.primary}18`,
            borderRadius: "999px",
            padding: "3px 7px",
            letterSpacing: "0.5px",
            flexShrink: 0
          }, children: "fx" }),
          /* @__PURE__ */ e.jsxs("div", { style: { minWidth: 0, flex: 1 }, children: [
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", minWidth: 0 }, children: [
              /* @__PURE__ */ e.jsx("b", { style: { fontWeight: 600, display: "block", minWidth: 0, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: t.label || "Formula" }),
              /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: f.textSec, fontFamily: "monospace", flexShrink: 0 }, children: J(t) }),
              /* @__PURE__ */ e.jsx("span", { style: { fontSize: "9px", color: f.textSec, border: `1px solid ${f.border}`, borderRadius: "999px", padding: "1px 6px", flexShrink: 0 }, children: Fe(t.formulaScope) ? "columns" : "values" })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: {
              marginTop: "2px",
              fontSize: "10px",
              lineHeight: 1.35,
              color: f.textSec,
              fontFamily: "monospace",
              whiteSpace: "nowrap",
              overflow: "hidden",
              textOverflow: "ellipsis"
            }, children: [
              "=",
              C
            ] }),
            M && /* @__PURE__ */ e.jsxs("div", { style: { marginTop: "2px", fontSize: "9px", color: "#B45309" }, children: [
              "⚠ ",
              Fn[M] || M
            ] })
          ] })
        ] }),
        /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "4px", marginLeft: "8px", alignItems: "center", flexShrink: 0 }, children: [
          o && /* @__PURE__ */ e.jsx("span", { style: {
            fontSize: "9px",
            color: f.primary,
            background: `${f.primary}14`,
            borderRadius: "999px",
            padding: "2px 6px",
            flexShrink: 0
          }, children: "Active" }),
          /* @__PURE__ */ e.jsx(
            "span",
            {
              onClick: (A) => {
                A.stopPropagation(), l(n);
              },
              style: { cursor: "pointer", color: "#9CA3AF", display: "flex", alignItems: "center" },
              children: /* @__PURE__ */ e.jsx($.Close, {})
            }
          )
        ] }),
        /* @__PURE__ */ e.jsx(
          mr,
          {
            item: t,
            idx: n,
            setValConfigs: x,
            theme: f,
            valueSelectStyle: s,
            colFields: b,
            fixedSparklineValueKeySet: W,
            showNotification: P
          }
        ),
        y && y.zone === E && y.idx === n + 1 && /* @__PURE__ */ e.jsx("div", { className: "sp-drop-line", style: { ...j.dropLine, bottom: -2 } })
      ]
    }
  );
}
const Fn = {
  self_reference: "Formula references itself (server)",
  circular_reference: "Circular dependency with another formula (server)",
  expression_error: "Expression could not be evaluated (server)",
  missing_reference: "Unknown field reference (server)"
};
function En({ item: t, idx: n, valConfigs: o, setValConfigs: i, theme: l, onClose: x, onRemove: f, displayedColumnOptions: j = [], availableRawFields: y = [], serverError: E = null }) {
  const s = p.useRef(null), [b, W] = p.useState({
    label: t.label || "",
    formula: t.formula || "",
    formulaRef: J(t),
    formulaScope: Ue(t.formulaScope)
  }), P = p.useRef(t);
  P.current = t, p.useEffect(() => {
    const g = P.current;
    W({
      label: g.label || "",
      formula: g.formula || "",
      formulaRef: J(g),
      formulaScope: Ue(g.formulaScope)
    });
  }, [t.field]), p.useEffect(() => {
    if (!s.current) return;
    s.current.focus();
    const g = s.current.value.length;
    s.current.setSelectionRange(g, g);
  }, [t.field]);
  const M = p.useMemo(
    () => o.filter(
      /** @param {any} [config] @returns {any} */
      (g) => g && g.field
    ),
    [o]
  ), z = p.useMemo(
    () => M.filter(
      /** @param {any} [config] @returns {any} */
      (g) => g.agg !== "formula"
    ),
    [M]
  ), m = p.useMemo(
    () => M.filter(
      /** @param {any} [config] @returns {any} */
      (g) => g.agg === "formula" && g.field !== t.field
    ),
    [t.field, M]
  ), C = p.useMemo(
    () => (Array.isArray(j) ? j : []).filter((g) => g && g.id && g.id !== t.field),
    [j, t.field]
  ), A = p.useMemo(
    () => {
      const g = new Set(M.map(
        /** @param {any} [c] @returns {any} */
        (F) => F.field
      ).filter(Boolean));
      return (Array.isArray(y) ? y : []).filter((F) => !g.has(F));
    },
    [y, M]
  ), T = p.useMemo(
    () => Rn(
      b.formula,
      M,
      t.field,
      b.formulaRef,
      b.formulaScope,
      C,
      A
    ),
    [C, b.formula, b.formulaRef, b.formulaScope, t.field, M, A]
  ), N = p.useMemo(
    () => $n(l, T.tone),
    [T.tone, l]
  ), R = p.useMemo(
    () => Fe(b.formulaScope) ? Dn(C) : An(z),
    [C, b.formulaScope, z]
  ), O = p.useMemo(
    () => Fe(b.formulaScope) ? ir(C) || "[column_id] - [other_column_id]" : Dt(z) || `${Ee(b.formulaRef || t.field)} * 100`,
    [C, b.formulaRef, b.formulaScope, t.field, z]
  ), a = b.label !== (t.label || "") || b.formula !== (t.formula || "") || b.formulaRef !== J(t) || b.formulaScope !== Ue(t.formulaScope), k = p.useCallback(() => {
    const g = _e(b.formulaRef, t.field);
    i(
      /** @param {any} [prev] @returns {any} */
      (F) => {
        const V = [...F], D = V[n];
        if (!D) return F;
        const H = J(D);
        let Z = g;
        const Q = new Set(
          V.filter((U, ee) => U && ee !== n).map((U) => U.agg === "formula" ? J(U) : U.field).filter(Boolean).map((U) => String(U).toLowerCase())
        );
        if (Q.has(Z.toLowerCase())) {
          let U = 2, ee = `${Z}${U}`;
          for (; Q.has(ee.toLowerCase()); )
            U += 1, ee = `${Z}${U}`;
          Z = ee;
        }
        if (V[n] = {
          ...D,
          label: b.label,
          formula: b.formula,
          formulaRef: Z,
          formulaScope: b.formulaScope
        }, H && H !== Z)
          for (let U = 0; U < V.length; U += 1) {
            if (U === n) continue;
            const ee = V[U];
            !ee || ee.agg !== "formula" || !ee.formula || (V[U] = {
              ...ee,
              formula: jn(ee.formula, H, Z)
            });
          }
        return V;
      }
    );
  }, [b.formula, b.formulaRef, b.formulaScope, b.label, n, t.field, i]), w = p.useCallback(() => {
    W({
      label: t.label || "",
      formula: t.formula || "",
      formulaRef: J(t),
      formulaScope: Ue(t.formulaScope)
    }), x();
  }, [t.field, t.formula, t.formulaRef, t.formulaScope, t.label, x]), B = p.useCallback((g) => {
    const F = s.current;
    if (!F) return;
    const V = b.formula || "", D = F.selectionStart ?? V.length, H = F.selectionEnd ?? V.length, Z = `${V.slice(0, D)}${g}${V.slice(H)}`;
    W(
      /** @param {any} [prev] @returns {any} */
      (U) => ({ ...U, formula: Z })
    );
    const Q = D + g.length;
    setTimeout(() => {
      s.current && (s.current.focus(), s.current.setSelectionRange(Q, Q));
    }, 0);
  }, [b.formula]), _ = p.useCallback(() => {
    k(), x();
  }, [k, x]), Y = {
    border: `1px solid ${l.border}`,
    background: l.background,
    color: l.text,
    borderRadius: "999px",
    cursor: "pointer",
    padding: "3px 9px",
    fontSize: "10px",
    lineHeight: "16px"
  }, L = {
    border: `1px solid ${l.border}`,
    background: l.headerSubtleBg || l.background,
    color: l.text,
    borderRadius: "6px",
    cursor: "pointer",
    padding: "3px 8px",
    fontSize: "10px",
    lineHeight: "16px",
    fontFamily: "monospace"
  };
  return /* @__PURE__ */ e.jsx(
    "div",
    {
      onClick: w,
      style: {
        position: "fixed",
        inset: 0,
        zIndex: 10006,
        background: "rgba(2, 6, 23, 0.45)",
        display: "flex",
        alignItems: "center",
        justifyContent: "center",
        padding: "24px"
      },
      children: /* @__PURE__ */ e.jsxs(
        "div",
        {
          onClick: (g) => g.stopPropagation(),
          onKeyDown: (g) => {
            g.key === "Escape" && w(), (g.ctrlKey || g.metaKey) && g.key === "Enter" && _();
          },
          style: {
            width: "min(760px, 92vw)",
            maxHeight: "80vh",
            overflowY: "auto",
            background: l.surfaceBg || l.background || "#fff",
            border: `1px solid ${l.border}`,
            borderRadius: l.radius || "16px",
            boxShadow: l.shadowMd || "0 18px 40px rgba(0,0,0,0.28)",
            padding: "18px"
          },
          children: [
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "12px", marginBottom: "14px" }, children: [
              /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "15px", fontWeight: 800, color: l.text }, children: "Formula Editor" }),
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "11px", color: l.textSec }, children: "Use a stable reference key for formulas. Renaming the key updates dependent formulas." })
              ] }),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: w,
                  style: {
                    border: `1px solid ${l.border}`,
                    background: l.headerSubtleBg || l.background,
                    color: l.text,
                    borderRadius: "8px",
                    padding: "7px 10px",
                    fontSize: "11px",
                    fontWeight: 700,
                    cursor: "pointer"
                  },
                  children: "Close"
                }
              )
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "12px", flexWrap: "wrap", marginBottom: "12px" }, children: [
              /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", flexDirection: "column", gap: "4px", flex: 1, minWidth: "180px" }, children: [
                /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px" }, children: "Label" }),
                /* @__PURE__ */ e.jsx(
                  "input",
                  {
                    value: b.label,
                    onChange: (g) => W(
                      /** @param {any} [prev] @returns {any} */
                      (F) => ({ ...F, label: g.target.value })
                    ),
                    placeholder: "Formula label",
                    style: {
                      border: `1px solid ${l.border}`,
                      background: l.background,
                      color: l.text,
                      borderRadius: "8px",
                      padding: "8px 10px",
                      fontSize: "12px",
                      fontWeight: 600,
                      outline: "none"
                    }
                  }
                )
              ] }),
              /* @__PURE__ */ e.jsxs("label", { style: { minWidth: "180px", flex: "0 0 auto", display: "flex", flexDirection: "column", gap: "4px" }, children: [
                /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px" }, children: "Reference key" }),
                /* @__PURE__ */ e.jsx(
                  "input",
                  {
                    value: b.formulaRef,
                    onChange: (g) => W(
                      /** @param {any} [prev] @returns {any} */
                      (F) => ({ ...F, formulaRef: _e(g.target.value, t.field) })
                    ),
                    placeholder: "formula1",
                    style: {
                      border: `1px solid ${l.border}`,
                      background: l.headerSubtleBg || l.background,
                      color: l.text,
                      borderRadius: "8px",
                      padding: "8px 10px",
                      fontSize: "12px",
                      fontFamily: "monospace",
                      outline: "none"
                    }
                  }
                )
              ] }),
              /* @__PURE__ */ e.jsxs("label", { style: { minWidth: "180px", flex: "0 0 auto", display: "flex", flexDirection: "column", gap: "4px" }, children: [
                /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px" }, children: "Formula type" }),
                /* @__PURE__ */ e.jsxs(
                  ne,
                  {
                    size: "sm",
                    "aria-label": "Formula type",
                    value: b.formulaScope,
                    onChange: (g) => {
                      const F = Ue(g.target.value);
                      W(
                        /** @param {any} [prev] @returns {any} */
                        (V) => ({
                          ...V,
                          formulaScope: F,
                          formula: V.formula || (F === "columns" ? ir(C) : Dt(z))
                        })
                      );
                    },
                    style: {
                      border: `1px solid ${l.border}`,
                      background: l.headerSubtleBg || l.background,
                      color: l.text,
                      borderRadius: "8px",
                      padding: "8px 10px",
                      fontSize: "12px",
                      outline: "none",
                      width: "100%"
                    },
                    children: [
                      /* @__PURE__ */ e.jsx("option", { value: "measures", children: "Value formula" }),
                      /* @__PURE__ */ e.jsx("option", { value: "columns", children: "Displayed columns" })
                    ]
                  }
                )
              ] })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { marginBottom: "12px" }, children: [
              /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "4px" }, children: "Formula" }),
              /* @__PURE__ */ e.jsx(
                "textarea",
                {
                  ref: s,
                  value: b.formula,
                  onChange: (g) => W(
                    /** @param {any} [prev] @returns {any} */
                    (F) => ({ ...F, formula: g.target.value })
                  ),
                  placeholder: O,
                  rows: 4,
                  style: {
                    width: "100%",
                    boxSizing: "border-box",
                    resize: "vertical",
                    border: `1px solid ${l.border}`,
                    background: l.background,
                    color: l.text,
                    borderRadius: "10px",
                    fontFamily: "monospace",
                    fontSize: "12px",
                    lineHeight: 1.5,
                    padding: "10px 12px",
                    outline: "none"
                  }
                }
              )
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", justifyContent: "space-between", gap: "8px", flexWrap: "wrap", marginBottom: "12px" }, children: [
              /* @__PURE__ */ e.jsx("div", { style: {
                padding: "5px 9px",
                borderRadius: "999px",
                border: `1px solid ${N.border}`,
                background: N.background,
                color: N.text,
                fontSize: "10px",
                lineHeight: "14px"
              }, children: T.text }),
              /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec }, children: "Ctrl/Cmd + Enter applies" })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "8px", flexWrap: "wrap", marginBottom: "12px" }, children: [
              R.map(
                /** @param {any} [template] @returns {any} */
                (g) => /* @__PURE__ */ e.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: () => W(
                      /** @param {any} [prev] @returns {any} */
                      (F) => ({ ...F, formula: g.value })
                    ),
                    style: Y,
                    children: g.label
                  },
                  g.label
                )
              ),
              ["+", "-", "*", "/", "(", ")", "* 100"].map((g) => /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onMouseDown: (F) => F.preventDefault(),
                  onClick: () => B(g),
                  style: L,
                  children: g
                },
                g
              ))
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "grid", gridTemplateColumns: "1fr", gap: "12px", marginBottom: "14px" }, children: [
              Fe(b.formulaScope) ? /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "6px" }, children: "Rendered Columns" }),
                /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
                  C.map(
                    /** @param {any} [column] @returns {any} */
                    (g) => /* @__PURE__ */ e.jsx(
                      "button",
                      {
                        type: "button",
                        onMouseDown: (F) => F.preventDefault(),
                        onClick: () => B(se(g.id)),
                        style: Y,
                        title: `Insert ${g.id}`,
                        children: g.label || g.id
                      },
                      g.id
                    )
                  ),
                  C.length === 0 && /* @__PURE__ */ e.jsx("span", { style: { fontSize: "11px", color: l.textSec }, children: "Render the pivot once, or type a bracketed column id directly." })
                ] })
              ] }) : /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "6px" }, children: "Measures" }),
                /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: z.map(
                  /** @param {any} [config] @returns {any} */
                  (g) => /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onMouseDown: (F) => F.preventDefault(),
                      onClick: () => B(Ee(g.field)),
                      style: Y,
                      title: `Insert ${g.field}`,
                      children: g.field
                    },
                    g.field
                  )
                ) })
              ] }),
              !Fe(b.formulaScope) && m.length > 0 && /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "6px" }, children: "Formula References" }),
                /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: m.map(
                  /** @param {any} [config] @returns {any} */
                  (g) => /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onMouseDown: (F) => F.preventDefault(),
                      onClick: () => B(Ee(J(g))),
                      style: Y,
                      title: `${J(g)}${g.label ? ` (${g.label})` : ""}`,
                      children: J(g)
                    },
                    g.field
                  )
                ) })
              ] }),
              !Fe(b.formulaScope) && A.length > 0 && /* @__PURE__ */ e.jsxs("div", { children: [
                /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: l.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "6px" }, children: "Data Fields (auto-aggregated as sum)" }),
                /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: A.map(
                  /** @param {any} [f] @returns {any} */
                  (g) => /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onMouseDown: (F) => F.preventDefault(),
                      onClick: () => B(Ee(g)),
                      style: { ...Y, borderColor: `${l.primary}66`, color: l.primary, background: `${l.primary}0d` },
                      title: `Insert: ${g}`,
                      children: ke(g)
                    },
                    g
                  )
                ) })
              ] })
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", justifyContent: "space-between", gap: "8px", flexWrap: "wrap" }, children: [
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  onClick: () => {
                    f(n), x();
                  },
                  style: {
                    border: `1px solid ${l.border}`,
                    background: l.background,
                    color: l.textSec,
                    borderRadius: "8px",
                    padding: "8px 12px",
                    fontSize: "11px",
                    fontWeight: 700,
                    cursor: "pointer"
                  },
                  children: "Delete Formula"
                }
              ),
              /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "8px", flexWrap: "wrap" }, children: [
                /* @__PURE__ */ e.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: w,
                    style: {
                      border: `1px solid ${l.border}`,
                      background: l.background,
                      color: l.textSec,
                      borderRadius: "8px",
                      padding: "8px 12px",
                      fontSize: "11px",
                      fontWeight: 700,
                      cursor: "pointer"
                    },
                    children: "Cancel"
                  }
                ),
                /* @__PURE__ */ e.jsx(
                  "button",
                  {
                    type: "button",
                    onClick: _,
                    disabled: !a,
                    style: {
                      border: `1px solid ${a ? `${l.primary}66` : l.border}`,
                      background: a ? `${l.primary}14` : l.background,
                      color: a ? l.primary : l.textSec,
                      borderRadius: "8px",
                      padding: "8px 12px",
                      fontSize: "11px",
                      fontWeight: 700,
                      cursor: a ? "pointer" : "default",
                      opacity: a ? 1 : 0.7
                    },
                    children: "Apply"
                  }
                )
              ] })
            ] })
          ]
        }
      )
    }
  );
}
function ar({ measureAxis: t, setMeasureAxis: n, theme: o, valueSelectStyle: i, regularValueCount: l }) {
  const x = p.useMemo(() => Je(t), [t]), f = p.useCallback((y) => {
    typeof n == "function" && n(
      /** @param {any} [previous] @returns {any} */
      (E) => ({
        ...Je(E),
        ...typeof y == "function" ? y(Je(E)) : y
      })
    );
  }, [n]), j = {
    ...i,
    width: "112px",
    padding: "3px 6px",
    fontSize: "10px"
  };
  return /* @__PURE__ */ e.jsxs("div", { style: {
    display: "flex",
    alignItems: "center",
    gap: "6px",
    flexWrap: "wrap",
    padding: "6px",
    border: `1px solid ${o.border}`,
    borderRadius: o.radiusSm || "6px",
    background: o.surfaceInset || o.headerSubtleBg || o.background
  }, children: [
    /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", color: o.textSec, fontWeight: 700, textTransform: "uppercase" }, children: "Values as" }),
    /* @__PURE__ */ e.jsxs(
      ne,
      {
        size: "sm",
        value: x.placement,
        onChange: (y) => f({ placement: y.target.value }),
        style: { ...i, width: "104px" },
        title: "Values placement",
        children: [
          /* @__PURE__ */ e.jsx("option", { value: "none", children: "Columns" }),
          /* @__PURE__ */ e.jsx("option", { value: "rows", children: "Rows" }),
          /* @__PURE__ */ e.jsx("option", { value: "columns", children: "Column Axis" })
        ]
      }
    ),
    x.placement !== "none" && /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
      /* @__PURE__ */ e.jsx(
        "input",
        {
          value: x.labelField,
          onChange: (y) => f({ labelField: y.target.value }),
          style: j,
          title: "Measure label field"
        }
      ),
      /* @__PURE__ */ e.jsx(
        "input",
        {
          value: x.valueField,
          onChange: (y) => f({ valueField: y.target.value }),
          style: { ...j, width: "82px" },
          title: "Measure value field"
        }
      ),
      /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", alignItems: "center", gap: "4px", fontSize: "10px", color: o.textSec }, children: [
        /* @__PURE__ */ e.jsx(
          "input",
          {
            type: "checkbox",
            checked: x.suppressEmptyMembers,
            onChange: (y) => f({ suppressEmptyMembers: y.target.checked })
          }
        ),
        "Empty"
      ] }),
      /* @__PURE__ */ e.jsxs("label", { style: { display: "flex", alignItems: "center", gap: "4px", fontSize: "10px", color: o.textSec }, children: [
        /* @__PURE__ */ e.jsx(
          "input",
          {
            type: "checkbox",
            checked: x.suppressZeroMembers,
            onChange: (y) => f({ suppressZeroMembers: y.target.checked })
          }
        ),
        "Zero"
      ] })
    ] }),
    /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: o.textSec }, children: [
      l,
      " selected"
    ] })
  ] });
}
const vr = "serverside-pivot:sidebar:modeling-open";
function Mn() {
  try {
    return typeof window < "u" && window.localStorage ? window.localStorage.getItem(vr) === "true" : !1;
  } catch {
    return !1;
  }
}
function _n(t) {
  try {
    typeof window < "u" && window.localStorage && window.localStorage.setItem(vr, t ? "true" : "false");
  } catch {
  }
}
const Bn = p.memo(
  /** @param {any} p0 @returns {any} */
  function({
    sidebarTab: n,
    setSidebarTab: o,
    rowFields: i,
    setRowFields: l,
    colFields: x,
    setColFields: f,
    valConfigs: j,
    setValConfigs: y,
    measureAxis: E = {},
    setMeasureAxis: s = null,
    columnVisibility: b,
    setColumnVisibility: W,
    columnPinning: P,
    setColumnPinning: M,
    availableFields: z,
    table: m,
    pinningPresets: C,
    showNotification: A,
    filterAnchorEl: T,
    setFilterAnchorEl: N,
    colSearch: R,
    setColSearch: O,
    colTypeFilter: a,
    setColTypeFilter: k,
    selectedCols: w,
    setSelectedCols: B,
    dropLine: _,
    onDragStart: Y,
    onDragOver: L,
    onDrop: g,
    onDragEnd: F,
    onKeyboardFieldDrop: V,
    handleHeaderFilter: D,
    handleFilterClick: H,
    requestFilterOptions: Z,
    handleExpandAllRows: Q,
    handlePinColumn: U,
    toggleAllColumnsPinned: ee,
    activeFilterCol: zt,
    closeFilterPopover: le,
    filterOptions: we,
    filterOptionMeta: We = {},
    clientFilterOptionMap: Ce = {},
    data: fe,
    sidebarWidth: Re,
    setSidebarWidth: ce,
    fieldPanelSizes: Ae,
    setFieldPanelSizes: ge,
    fixedSparklineValueKeys: me = [],
    sparklineFields: Ve = null,
    displayedColumnOptions: ve = [],
    reportEditorSelection: pt = null,
    showReportConfigColumn: ut = !0,
    setShowReportConfigColumn: Sr = null,
    formulaErrors: Ie = {},
    serverSide: Qe = !1
  }) {
    Xr("SidebarPanel");
    const { theme: d, styles: G } = qr(), {
      filters: pe,
      setFilters: xt,
      pivotMode: jr,
      reportDef: kr,
      setReportDef: wr,
      savedReports: Cr,
      setSavedReports: Rr,
      activeReportId: Ar,
      setActiveReportId: Dr,
      customDimensions: Se,
      setCustomDimensions: Ft
    } = Jr(), [et, Et] = p.useState({ columnId: null, anchorEl: null }), [Te, Be] = p.useState(null), [ye, De] = p.useState(null), [$e, ft] = p.useState("report"), tt = p.useRef(null), [$r, rt] = p.useState(null), ue = p.useRef(null), Mt = p.useRef(0), Ke = p.useRef(null), he = p.useRef(null), [q, gt] = p.useState(null), [yt, _t] = p.useState(""), [ht, zr] = p.useState(() => Mn()), Fr = p.useCallback(() => {
      zr(
        /** @param {boolean} previous */
        (r) => {
          const u = !r;
          return _n(u), u;
        }
      );
    }, []), bt = p.useMemo(
      () => new Set(Array.isArray(me) ? me : []),
      [me]
    ), te = p.useCallback(
      (r) => Qr(r, Se),
      [Se]
    ), Wt = p.useMemo(
      () => Je(E),
      [E]
    ), je = Wt.labelField || "Measure Name", Le = p.useMemo(
      () => (z || []).filter(
        /** @param {any} [field] @returns {any} */
        (r) => r
      ),
      [z]
    ), re = p.useMemo(
      () => Le.filter(
        /** @param {any} [field] @returns {any} */
        (r) => r && !sr(r)
      ),
      [Le]
    ), Ye = Array.isArray(j) && j.length > 0 && je && !Le.includes(je), Pe = p.useMemo(
      () => Ye ? [je, ...Le] : Le,
      [Le, je, Ye]
    ), Ze = yt.trim().toLowerCase(), nt = p.useCallback((r) => {
      if (!Ze) return !0;
      const u = Ye && r === je ? "measure name measure names metric metrics value values" : "";
      return String(r || "").toLowerCase().includes(Ze) || String(te(r) || "").toLowerCase().includes(Ze) || u.includes(Ze);
    }, [te, je, Ze, Ye]), mt = p.useMemo(
      () => Pe.length > 8 ? Pe.filter(nt) : Pe,
      [Pe, nt]
    ), vt = p.useMemo(
      () => re.length > 8 ? re.filter(nt) : re,
      [re, nt]
    ), It = p.useCallback((r) => {
      l(
        /** @param {any} [prev] @returns {any} */
        (u) => (u || []).filter(
          /** @param {any} [item] @returns {any} */
          (c) => c !== r
        )
      ), f(
        /** @param {any} [prev] @returns {any} */
        (u) => (u || []).filter(
          /** @param {any} [item] @returns {any} */
          (c) => c !== r
        )
      ), y(
        /** @param {any} [prev] @returns {any} */
        (u) => (u || []).filter(
          /** @param {any} [item] @returns {any} */
          (c) => !(c && c.field === r)
        )
      ), xt(
        /** @param {any} [prev] @returns {any} */
        (u) => {
          if (!u || !Object.prototype.hasOwnProperty.call(u, r)) return u;
          const c = { ...u };
          return delete c[r], c;
        }
      );
    }, [f, xt, l, y]), Er = p.useCallback((r) => {
      const u = ue.current;
      if (!u) return;
      const c = 60, h = 12, v = u.getBoundingClientRect(), I = r.clientY, X = I - v.top, S = v.bottom - I;
      let K = 0;
      if (X < c && X >= 0 ? K = -1 : S < c && S >= 0 && (K = 1), K === 0) {
        he.current && (cancelAnimationFrame(he.current), he.current = null);
        return;
      }
      const ie = () => {
        ue.current && (ue.current.scrollTop += K * h, he.current = requestAnimationFrame(ie));
      };
      he.current || (he.current = requestAnimationFrame(ie));
    }, []), Tt = p.useCallback(() => {
      he.current && (cancelAnimationFrame(he.current), he.current = null);
    }, []), xe = p.useMemo(
      () => j.filter(
        /** @param {any} [config] @returns {any} */
        (r) => r && r.agg === "formula"
      ),
      [j]
    ), ze = p.useMemo(
      () => xe.length,
      [xe]
    ), Oe = p.useMemo(
      () => j.filter(
        /** @param {any} [config] @returns {any} */
        (r) => r && r.agg !== "formula"
      ).length,
      [j]
    ), Mr = p.useMemo(() => [
      { id: "rows", label: "Rows", icon: /* @__PURE__ */ e.jsx($.List, {}) },
      { id: "cols", label: "Columns", icon: /* @__PURE__ */ e.jsx($.Columns, {}) },
      { id: "vals", label: "Values", icon: /* @__PURE__ */ e.jsx($.Sigma, {}) },
      { id: "filter", label: "Filters", icon: /* @__PURE__ */ e.jsx($.Filter, {}) }
    ], []), Ge = p.useMemo(() => ({
      filter: Object.keys(pe || {}).filter((r) => r !== "global"),
      rows: i || [],
      cols: x || [],
      vals: j || []
    }), [x, pe, i, j]), lt = p.useCallback(() => {
      q && A && A("Keyboard move cancelled.", "info"), gt(null);
    }, [q, A]), Bt = p.useCallback((r, u, c, h) => {
      if (typeof V != "function") return;
      gt({ field: r, zone: u, idx: c, label: h }), A && A(`Picked up ${h}. Focus a target field or zone and press Enter.`, "info");
    }, [V, A]), it = p.useCallback((r, u = null) => {
      if (!q || typeof V != "function") return !1;
      const c = Ge[r] || [], h = Number(u), v = Number.isFinite(h) ? Math.max(0, Math.min(Math.floor(h), c.length)) : c.length, I = V({
        field: q.field,
        srcZone: q.zone,
        srcIdx: q.idx,
        targetZone: r,
        targetIdx: v,
        source: "layout:keyboard-drop"
      });
      return I !== !1 && (A && A(`Moved ${q.label}.`, "success"), gt(null)), I !== !1;
    }, [q, V, A, Ge]), Lt = p.useCallback((r, u, c, h, v) => {
      if (!lr(r.target)) {
        if (r.key === "Escape") {
          r.preventDefault(), r.stopPropagation(), lt();
          return;
        }
        r.key !== "Enter" && r.key !== " " || (r.preventDefault(), r.stopPropagation(), q ? it(c, h) : Bt(u, c, h, v));
      }
    }, [lt, it, q, Bt]), _r = p.useCallback((r, u) => {
      if (!lr(r.target)) {
        if (r.key === "Escape") {
          r.preventDefault(), r.stopPropagation(), lt();
          return;
        }
        !q || r.key !== "Enter" && r.key !== " " || (r.preventDefault(), r.stopPropagation(), it(u, (Ge[u] || []).length));
      }
    }, [lt, it, q, Ge]), Wr = p.useCallback((r) => {
      r.preventDefault();
      const u = r.clientX, c = Re || 288;
      Ke.current = { startX: u, startWidth: c };
      const h = document.body.style.cursor, v = document.body.style.userSelect;
      document.body.style.cursor = "col-resize", document.body.style.userSelect = "none";
      const I = (S) => {
        if (!Ke.current) return;
        const K = S.clientX - Ke.current.startX, ie = Math.max(200, Math.min(600, Ke.current.startWidth + K));
        ce(ie);
      }, X = () => {
        Ke.current = null, document.body.style.cursor = h, document.body.style.userSelect = v, window.removeEventListener("mousemove", I), window.removeEventListener("mouseup", X), window.removeEventListener("blur", X);
      };
      window.addEventListener("mousemove", I), window.addEventListener("mouseup", X), window.addEventListener("blur", X);
    }, [Re, ce]), Ir = p.useCallback(() => ue.current ? ue.current.getBoundingClientRect().width : Re || 288, [Re]), Tr = p.useCallback((r) => {
      if (typeof ce != "function") return;
      const u = Math.max(200, Math.min(600, Math.round(r)));
      ce(
        /** @param {any} [prev] @returns {any} */
        (c) => c === u ? c : u
      );
    }, [ce]), Br = p.useCallback((r, u) => {
      typeof ge == "function" && ge(
        /** @param {any} [prev] @returns {any} */
        (c) => {
          const h = en(c, r, u), v = c && c[r] ? c[r] : null, I = h[r];
          return v && v.width === I.width && v.height === I.height ? c : h;
        }
      );
    }, [ge]), Pt = G.dropZone && G.dropZone.padding || "8px", Ot = p.useMemo(() => {
      const r = { ...G.dropZone || {} };
      return delete r.minHeight, delete r.maxHeight, delete r.overflowY, delete r.padding, delete r.border, delete r.boxShadow, r;
    }, [G.dropZone]), Nt = p.useCallback((r) => {
      if (we && we[r]) return we[r];
      if (Ce && Ce[r]) return Ce[r];
      if (!m || !m.getColumn) return [];
      if (!m.getColumn(r)) return [];
      const c = /* @__PURE__ */ new Set();
      return (m.getCoreRowModel ? m.getCoreRowModel().rows : []).forEach(
        /** @param {any} [row] @returns {any} */
        (v) => {
          const I = v.getValue(r);
          I != null && I !== "" && c.add(I);
        }
      ), Array.from(c).sort((v, I) => String(v).localeCompare(String(I), void 0, { numeric: !0, sensitivity: "base" }));
    }, [Ce, we, m]), be = p.useMemo(() => ({
      border: `1px solid ${d.border}`,
      background: d.headerSubtleBg || d.surfaceInset || d.background,
      color: d.text,
      cursor: "pointer",
      borderRadius: d.radiusSm || "8px",
      fontSize: "11px",
      lineHeight: 1.2,
      padding: "2px 6px",
      minHeight: "24px",
      outline: "none"
    }), [d.background, d.border, d.headerSubtleBg, d.radiusSm, d.surfaceInset, d.text]), Ht = p.useCallback((r, u) => {
      y(
        /** @param {any} [prev] @returns {any} */
        (c) => {
          const h = [...c], v = h[r];
          if (!v) return c;
          if (Xt(u) && !v.weightField) {
            const I = Array.isArray(re) && re.length > 0 ? re.find((K) => K !== v.field) || re[0] : "", X = typeof window < "u" ? window.prompt(
              `Weight field for weighted average of ${ke(v.field)}`,
              v.weightField || I || ""
            ) : v.weightField || I || "", S = typeof X == "string" ? X.trim() : "";
            return S ? Array.isArray(re) && re.length > 0 && !re.includes(S) ? (A && A(`Unknown weight field: ${S}`, "warning"), c) : (h[r] = { ...v, agg: u, weightField: S }, h) : (A && A("Weighted average requires a weight field.", "warning"), c);
          }
          return h[r] = { ...v, agg: u }, h;
        }
      );
    }, [re, y, A]), Lr = p.useCallback((r, u) => {
      if (!u) {
        A && A("Weighted average requires a weight field.", "warning");
        return;
      }
      y(
        /** @param {any} [prev] @returns {any} */
        (c) => {
          const h = [...c], v = h[r];
          return v ? (h[r] = { ...v, weightField: u }, h) : c;
        }
      );
    }, [y, A]), Pr = p.useCallback((r, u) => {
      y(
        /** @param {any} [prev] @returns {any} */
        (c) => {
          const h = [...c], v = h[r];
          return v ? (h[r] = {
            ...v,
            windowFn: u === "none" ? null : u
          }, h) : c;
        }
      );
    }, [y]), Ut = p.useCallback(() => {
      const r = Cn(j), u = j.filter(
        /** @param {any} [config] @returns {any} */
        (I) => I && I.agg !== "formula"
      ), c = `Formula ${ze + 1}`, h = Dt(u), v = Sn(c, j, r);
      Be(r), De(r), y(
        /** @param {any} [prev] @returns {any} */
        (I) => [
          ...I,
          {
            field: r,
            agg: "formula",
            label: c,
            formula: h,
            formulaRef: v,
            formulaScope: "measures"
          }
        ]
      ), A && (u.length === 0 ? A("Added a formula column. Add at least one regular value measure to reference in it.", "warning") : A(`Added ${c}.`, "success"));
    }, [ze, De, y, Be, A, j]), Or = (r, u) => {
      r.stopPropagation(), ue.current && (Mt.current = ue.current.scrollTop), Et(
        /** @param {any} [prev] @returns {any} */
        (c) => c.columnId === u ? { columnId: null, anchorEl: null } : { columnId: u, anchorEl: r.currentTarget }
      ), Z && Z(u);
    }, Nr = () => Et({ columnId: null, anchorEl: null });
    p.useEffect(() => {
      ue.current && et.columnId && (ue.current.scrollTop = Mt.current);
    }, [we, et.columnId]), p.useEffect(() => {
      if (xe.length === 0) {
        Te !== null && Be(null), ye !== null && De(null);
        return;
      }
      xe.some(
        /** @param {any} [config] @returns {any} */
        (u) => u.field === Te
      ) || Be(xe[xe.length - 1].field), ye && !xe.some(
        /** @param {any} [config] @returns {any} */
        (u) => u.field === ye
      ) && De(null);
    }, [Te, xe, ye]);
    const St = p.useMemo(
      () => j.findIndex(
        /** @param {any} [config] @returns {any} */
        (r) => r && r.agg === "formula" && r.field === ye
      ),
      [ye, j]
    ), jt = St >= 0 ? j[St] : null, Vt = p.useCallback((r) => {
      Be(r), De(r);
    }, []), Xe = p.useCallback((r) => {
      const u = j[r] && j[r].agg === "formula" ? j[r].field : null;
      if (y(
        /** @param {any} [prev] @returns {any} */
        (c) => c.filter(
          /** @param {any} [_] @param {any} [index] @returns {any} */
          (h, v) => v !== r
        )
      ), u && u === Te) {
        const c = xe.find(
          /** @param {any} [config] @returns {any} */
          (h) => h.field !== u
        );
        Be(c ? c.field : null);
      }
      u && u === ye && De(null);
    }, [Te, xe, ye, y, j]), Ne = jr === "report", Kt = Math.max(Re || 288, Ne ? 380 : 0), Yt = (r, u) => {
      if (r <= 8) return null;
      const c = yt.trim().length > 0;
      return /* @__PURE__ */ e.jsxs("div", { style: {
        display: "flex",
        alignItems: "center",
        gap: "6px",
        margin: "0 2px 8px",
        padding: "5px 8px",
        border: `1px solid ${d.border}`,
        borderRadius: d.radiusSm || "8px",
        background: d.headerSubtleBg || d.surfaceInset || d.background
      }, children: [
        /* @__PURE__ */ e.jsx($.Search, { style: { flexShrink: 0, color: d.textSec } }),
        /* @__PURE__ */ e.jsx(
          "input",
          {
            type: "search",
            "aria-label": "Search available fields",
            placeholder: `Search ${r} fields...`,
            value: yt,
            onChange: (h) => _t(h.target.value),
            style: {
              flex: 1,
              minWidth: 0,
              border: "none",
              outline: "none",
              background: "transparent",
              color: d.text,
              fontSize: "12px"
            }
          }
        ),
        c && /* @__PURE__ */ e.jsx(
          "button",
          {
            type: "button",
            "aria-label": "Clear available field search",
            title: "Clear search",
            onClick: () => _t(""),
            style: {
              border: "none",
              background: "transparent",
              color: d.textSec,
              cursor: "pointer",
              padding: 0,
              display: "flex",
              alignItems: "center"
            },
            children: /* @__PURE__ */ e.jsx($.Close, {})
          }
        ),
        c && /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: d.textSec, whiteSpace: "nowrap" }, children: [
          u,
          "/",
          r
        ] })
      ] });
    };
    return /* @__PURE__ */ e.jsxs("div", { style: { position: "relative", display: "flex", flexShrink: 0 }, children: [
      /* @__PURE__ */ e.jsxs("div", { ref: ue, style: { ...G.sidebar, width: `${Kt}px`, minWidth: `${Kt}px` }, role: "complementary", "aria-label": "Tool Panel", onDragOver: Er, onDragLeave: Tt, onDrop: Tt, children: [
        /* @__PURE__ */ e.jsx(
          "div",
          {
            id: "pivot-sidebar-keyboard-dnd-help",
            style: { position: "absolute", width: 1, height: 1, padding: 0, margin: -1, overflow: "hidden", clip: "rect(0 0 0 0)", whiteSpace: "nowrap", border: 0 },
            children: "Press Enter or Space on a field to pick it up. Focus a target field or zone and press Enter or Space to drop it. Press Escape to cancel."
          }
        ),
        Ne ? /* @__PURE__ */ e.jsxs("div", { role: "tablist", "aria-label": "Report Panel Tabs", style: { position: "relative", display: "grid", gridTemplateColumns: "repeat(3, 1fr)", borderBottom: `1px solid ${d.border}`, marginBottom: "16px" }, children: [
          [
            { id: "report", label: "Builder", icon: /* @__PURE__ */ e.jsx($.Report, {}) },
            { id: "fields", label: "Fields", icon: /* @__PURE__ */ e.jsx($.Sigma, {}) },
            { id: "columns", label: "Columns", icon: /* @__PURE__ */ e.jsx($.Columns, {}) }
          ].map((r, u, c) => /* @__PURE__ */ e.jsxs(
            "div",
            {
              role: "tab",
              tabIndex: 0,
              "aria-selected": $e === r.id,
              className: "sp-tab",
              onClick: () => ft(r.id),
              onKeyDown: (h) => {
                if (h.key === "Enter" || h.key === " ")
                  h.preventDefault(), ft(r.id);
                else if (h.key === "ArrowRight" || h.key === "ArrowLeft") {
                  h.preventDefault();
                  const v = h.key === "ArrowRight" ? 1 : -1, I = c[(u + v + c.length) % c.length];
                  I && ft(I.id);
                }
              },
              style: {
                padding: "8px 10px",
                cursor: "pointer",
                justifyContent: "center",
                fontWeight: $e === r.id ? 600 : 400,
                color: $e === r.id ? d.primary : d.textSec,
                display: "flex",
                alignItems: "center",
                gap: "5px",
                fontSize: "13px"
              },
              children: [
                r.icon,
                r.label
              ]
            },
            r.id
          )),
          /* @__PURE__ */ e.jsx(
            "div",
            {
              "aria-hidden": "true",
              style: {
                position: "absolute",
                bottom: "-1px",
                left: 0,
                width: "33.3333%",
                height: "2px",
                borderRadius: "2px 2px 0 0",
                background: d.primary,
                transform: `translateX(${Math.max(0, ["report", "fields", "columns"].indexOf($e)) * 100}%)`,
                transition: "transform 200ms var(--sp-ease-apple, cubic-bezier(0.22, 1, 0.36, 1))",
                pointerEvents: "none"
              }
            }
          )
        ] }) : /* @__PURE__ */ e.jsxs("div", { role: "tablist", "aria-label": "Tool Panel Tabs", style: { position: "relative", display: "grid", gridTemplateColumns: "repeat(3, 1fr)", borderBottom: `1px solid ${d.border}`, marginBottom: "16px" }, children: [
          /* @__PURE__ */ e.jsx(
            "div",
            {
              role: "tab",
              tabIndex: 0,
              "aria-selected": n === "fields",
              className: "sp-tab",
              onClick: () => o("fields"),
              onKeyDown: (r) => {
                r.key === "Enter" || r.key === " " ? (r.preventDefault(), o("fields")) : r.key === "ArrowRight" ? (r.preventDefault(), o("filters")) : r.key === "ArrowLeft" && (r.preventDefault(), o("columns"));
              },
              style: {
                padding: "8px 10px",
                cursor: "pointer",
                textAlign: "center",
                fontWeight: n === "fields" ? 600 : 400,
                color: n === "fields" ? d.primary : d.textSec
              },
              children: "Fields"
            }
          ),
          /* @__PURE__ */ e.jsxs(
            "div",
            {
              role: "tab",
              tabIndex: 0,
              "aria-selected": n === "filters",
              className: "sp-tab",
              onClick: () => o("filters"),
              onKeyDown: (r) => {
                r.key === "Enter" || r.key === " " ? (r.preventDefault(), o("filters")) : r.key === "ArrowRight" ? (r.preventDefault(), o("columns")) : r.key === "ArrowLeft" && (r.preventDefault(), o("fields"));
              },
              style: {
                padding: "8px 10px",
                cursor: "pointer",
                fontWeight: n === "filters" ? 600 : 400,
                color: n === "filters" ? d.primary : d.textSec,
                display: "flex",
                alignItems: "center",
                justifyContent: "center",
                gap: "6px"
              },
              children: [
                "Filters",
                Object.keys(pe).length > 0 && /* @__PURE__ */ e.jsx("div", { style: { width: "6px", height: "6px", borderRadius: "50%", background: "#d32f2f" } })
              ]
            }
          ),
          /* @__PURE__ */ e.jsx(
            "div",
            {
              role: "tab",
              tabIndex: 0,
              "aria-selected": n === "columns",
              className: "sp-tab",
              onClick: () => o("columns"),
              onKeyDown: (r) => {
                r.key === "Enter" || r.key === " " ? (r.preventDefault(), o("columns")) : r.key === "ArrowRight" ? (r.preventDefault(), o("fields")) : r.key === "ArrowLeft" && (r.preventDefault(), o("filters"));
              },
              style: {
                padding: "8px 10px",
                cursor: "pointer",
                textAlign: "center",
                fontWeight: n === "columns" ? 600 : 400,
                color: n === "columns" ? d.primary : d.textSec
              },
              children: "Columns"
            }
          ),
          /* @__PURE__ */ e.jsx(
            "div",
            {
              "aria-hidden": "true",
              style: {
                position: "absolute",
                bottom: "-1px",
                left: 0,
                width: "33.3333%",
                height: "2px",
                borderRadius: "2px 2px 0 0",
                background: d.primary,
                transform: `translateX(${Math.max(0, ["fields", "filters", "columns"].indexOf(n)) * 100}%)`,
                transition: "transform 200ms var(--sp-ease-apple, cubic-bezier(0.22, 1, 0.36, 1))",
                pointerEvents: "none"
              }
            }
          )
        ] }),
        Ne && $e === "report" ? /* @__PURE__ */ e.jsx("div", { style: { flex: 1, overflowY: "auto", padding: "0 12px 12px" }, children: /* @__PURE__ */ e.jsx(
          vn,
          {
            reportDef: kr,
            setReportDef: wr,
            availableFields: z,
            customDimensions: Se,
            theme: d,
            styles: G,
            data: fe,
            valConfigs: j,
            colFields: x,
            setColFields: f,
            setValConfigs: y,
            savedReports: Cr,
            setSavedReports: Rr,
            activeReportId: Ar,
            setActiveReportId: Dr,
            showNotification: A,
            requestedSelection: pt,
            showReportConfigColumn: ut,
            setShowReportConfigColumn: Sr
          }
        ) }) : Ne && $e === "fields" ? /* @__PURE__ */ e.jsxs("div", { style: { padding: "0 4px" }, children: [
          /* @__PURE__ */ e.jsx(
            rr,
            {
              availableFields: z,
              customDimensions: Se,
              setCustomDimensions: Ft,
              data: fe,
              theme: d,
              showNotification: A,
              getFieldLabel: te,
              onDeleteField: It
            }
          ),
          /* @__PURE__ */ e.jsxs("div", { style: { fontSize: "10px", color: d.textSec, textTransform: "uppercase", letterSpacing: "0.5px", marginBottom: "6px", padding: "0 2px" }, children: [
            /* @__PURE__ */ e.jsx($.Database, { style: { verticalAlign: "middle", marginRight: "4px" } }),
            "Available Fields — click to add"
          ] }),
          Yt(re.length, vt.length),
          /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexWrap: "wrap", gap: "4px", marginBottom: "14px" }, children: [
            vt.map(
              /** @param {any} [f] @returns {any} */
              (r) => {
                const u = j.some(
                  /** @param {any} [c] @returns {any} */
                  (c) => c && c.field === r && c.agg !== "formula"
                );
                return /* @__PURE__ */ e.jsxs(
                  "div",
                  {
                    onClick: () => {
                      u || y(
                        /** @param {any} [prev] @returns {any} */
                        (c) => [...c, { field: r, agg: "sum", label: te(r) }]
                      );
                    },
                    style: {
                      padding: "3px 9px",
                      fontSize: "11px",
                      lineHeight: 1.4,
                      fontWeight: 500,
                      borderRadius: "999px",
                      border: `1px solid ${u || d.isDark ? d.border : "#D7DDEA"}`,
                      background: u ? d.select || d.headerBg : d.isDark ? d.background : "#ffffff",
                      color: u ? d.primary : d.text,
                      cursor: u ? "default" : "pointer",
                      opacity: u ? 0.6 : 1,
                      userSelect: "none"
                    },
                    title: u ? `${te(r)} already in values` : `Add ${te(r)} to values`,
                    children: [
                      te(r),
                      u ? " ✓" : ""
                    ]
                  },
                  r
                );
              }
            ),
            re.length > 8 && vt.length === 0 && /* @__PURE__ */ e.jsx("div", { style: { width: "100%", padding: "8px 2px", fontSize: "11px", color: d.textSec }, children: "No fields match the current search." })
          ] }),
          /* @__PURE__ */ e.jsxs("div", { style: { borderTop: `1px solid ${d.border}`, paddingTop: "10px", marginBottom: "8px" }, children: [
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", padding: "0 2px 8px 2px", flexWrap: "wrap" }, children: [
              /* @__PURE__ */ e.jsx("button", { type: "button", onClick: Ut, style: { border: `1px solid ${d.primary}66`, background: `${d.primary}12`, color: d.primary, borderRadius: "999px", cursor: "pointer", padding: "4px 10px", fontSize: "11px", fontWeight: 700 }, children: "+ Add Formula" }),
              /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: d.textSec }, children: [
                Oe,
                " value",
                Oe === 1 ? "" : "s",
                " · ",
                ze,
                " formula",
                ze === 1 ? "" : "s"
              ] })
            ] }),
            /* @__PURE__ */ e.jsx(
              ar,
              {
                measureAxis: E,
                setMeasureAxis: s,
                theme: d,
                valueSelectStyle: be,
                regularValueCount: Oe
              }
            )
          ] }),
          j.map(
            /** @param {any} [item] @param {any} [idx] @returns {any} */
            (r, u) => {
              const c = r && r.agg === "formula";
              if (!r) return null;
              const h = $r === u;
              return /* @__PURE__ */ e.jsx(
                "div",
                {
                  draggable: !0,
                  onDragStart: () => {
                    tt.current = u;
                  },
                  onDragOver: (v) => {
                    v.preventDefault(), rt(u);
                  },
                  onDragLeave: () => rt(null),
                  onDrop: (v) => {
                    v.preventDefault();
                    const I = tt.current;
                    rt(null), tt.current = null, !(I === null || I === u) && y(
                      /** @param {any} [prev] @returns {any} */
                      (X) => {
                        const S = [...X], [K] = S.splice(I, 1);
                        return S.splice(u, 0, K), S;
                      }
                    );
                  },
                  onDragEnd: () => {
                    tt.current = null, rt(null);
                  },
                  style: { marginBottom: "6px", borderTop: h ? `2px solid ${d.primary}` : "2px solid transparent", cursor: "grab" },
                  children: c ? /* @__PURE__ */ e.jsx(or, { item: r, idx: u, selected: r.field === ye, onSelect: Vt, onRemove: Xe, setValConfigs: y, theme: d, styles: G, dropLine: null, zoneId: "vals", valueSelectStyle: be, colFields: x, fixedSparklineValueKeySet: bt, showNotification: A, serverError: Ie && Ie[r.field] || null }) : /* @__PURE__ */ e.jsxs("div", { style: { ...G.chip, flexWrap: "wrap", alignItems: "flex-start" }, children: [
                    /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", minWidth: 0, flex: 1 }, children: [
                      /* @__PURE__ */ e.jsx($.DragIndicator, { style: { flexShrink: 0, opacity: 0.4 } }),
                      /* @__PURE__ */ e.jsx("b", { style: { fontWeight: 500, minWidth: 0, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: te(r.field) })
                    ] }),
                    /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "4px", marginLeft: "8px", flexWrap: "nowrap", flexShrink: 0 }, children: [
                      /* @__PURE__ */ e.jsxs(ne, { size: "sm", "aria-label": "Aggregation", value: r.agg, onClick: (v) => v.stopPropagation(), onChange: (v) => Ht(u, v.target.value), style: { ...be, width: "78px" }, children: [
                        /* @__PURE__ */ e.jsx("option", { value: "sum", children: "Sum" }),
                        /* @__PURE__ */ e.jsx("option", { value: "avg", children: "Avg" }),
                        /* @__PURE__ */ e.jsx("option", { value: "count", children: "Cnt" }),
                        /* @__PURE__ */ e.jsx("option", { value: "min", children: "Min" }),
                        /* @__PURE__ */ e.jsx("option", { value: "max", children: "Max" }),
                        /* @__PURE__ */ e.jsx("option", { value: "weighted_avg", children: "WAvg" })
                      ] }),
                      /* @__PURE__ */ e.jsx("span", { onClick: () => Xe(u), style: { cursor: "pointer", color: "#9CA3AF", display: "flex", alignItems: "center" }, children: /* @__PURE__ */ e.jsx($.Close, {}) })
                    ] })
                  ] })
                },
                r.field || u
              );
            }
          ),
          j.length === 0 && /* @__PURE__ */ e.jsx("div", { style: { opacity: 0.5, fontSize: "11px", padding: "12px", textAlign: "center" }, children: "No value fields. Click a field above or add a formula." })
        ] }) : !Ne && n === "filters" ? /* @__PURE__ */ e.jsxs("div", { style: { flex: 1, overflowY: "auto", display: "flex", flexDirection: "column", padding: "8px" }, children: [
          /* @__PURE__ */ e.jsxs("div", { style: { marginBottom: "10px", display: "flex", alignItems: "center", background: d.background, borderRadius: "6px", padding: "4px 8px", border: `1px solid ${d.border}` }, children: [
            /* @__PURE__ */ e.jsx($.Search, {}),
            /* @__PURE__ */ e.jsx(
              "input",
              {
                placeholder: "Search columns...",
                value: R,
                onChange: (r) => O(r.target.value),
                style: { border: "none", background: "transparent", marginLeft: "10px", outline: "none", width: "100%", color: d.text, fontSize: "13px" }
              }
            )
          ] }),
          (() => {
            const c = z.map(
              /** @param {any} [field] @returns {any} */
              (h) => {
                const v = m.getColumn(h);
                return v || { id: h, header: te(h), columnDef: { header: te(h) } };
              }
            ).filter(
              /** @param {any} [col] @returns {any} */
              (h) => {
                const v = h.columnDef && typeof h.columnDef.header == "string" ? h.columnDef.header : typeof h.header == "string" ? h.header : h.id;
                return String(v).toLowerCase().includes(R.toLowerCase()) || h.id.toLowerCase().includes(R.toLowerCase());
              }
            );
            return /* @__PURE__ */ e.jsx("div", { style: { display: "flex", flexDirection: "column" }, children: c.map(
              /** @param {any} [col] @returns {any} */
              (h) => /* @__PURE__ */ e.jsx(
                on,
                {
                  column: h,
                  theme: d,
                  styles: G,
                  onFilter: (
                    /** @param {any} [val] @returns {any} */
                    ((v) => D(h.id, v))
                  ),
                  currentFilter: pe[h.id],
                  options: Nt(h.id),
                  optionMeta: We && We[h.id],
                  onSearchOptions: Qe ? (
                    /** @param {any} [search] @returns {any} */
                    ((v) => Z && Z(h.id, { search: v, offset: 0 }))
                  ) : void 0,
                  onLoadMoreOptions: Qe ? (
                    /** @param {any} [search] @param {any} [offset] @returns {any} */
                    ((v, I) => Z && Z(h.id, { search: v, offset: I }))
                  ) : void 0,
                  onOpen: Z
                },
                h.id
              )
            ) });
          })()
        ] }) : (Ne ? $e !== "columns" : n !== "columns") ? /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
          n === "fields" && /* @__PURE__ */ e.jsxs("div", { style: { flexShrink: 0, marginBottom: "16px" }, children: [
            /* @__PURE__ */ e.jsxs("div", { style: G.sectionTitleSm, children: [
              /* @__PURE__ */ e.jsx($.Database, {}),
              " Available Fields"
            ] }),
            Yt(Pe.length, mt.length),
            /* @__PURE__ */ e.jsxs(
              an,
              {
                panelId: "availableFields",
                panelLabel: "Available Fields",
                size: Ae && Ae.availableFields,
                onSizeChange: Br,
                getSidebarWidth: Ir,
                onSidebarWidthChange: Tr,
                theme: d,
                outerStyle: Ot,
                contentStyle: {
                  display: "flex",
                  flexDirection: "column",
                  gap: "1px",
                  padding: "2px 12px 12px 2px"
                },
                children: [
                  mt.map(
                    /** @param {any} [f] @returns {any} */
                    (r) => {
                      const u = Ye && r === je, c = u ? "Measure Names" : te(r), h = u ? "measureAxis" : "pool";
                      return /* @__PURE__ */ e.jsxs(
                        "div",
                        {
                          draggable: !0,
                          "data-sidebar-field-chip": u ? "measure-axis-label" : "available",
                          role: "button",
                          tabIndex: 0,
                          "aria-describedby": "pivot-sidebar-keyboard-dnd-help",
                          "aria-grabbed": q && q.zone === h && q.field === r ? "true" : "false",
                          "aria-label": `Move ${c}`,
                          onDragStart: (v) => Y(v, r, h),
                          onDragEnd: F,
                          onKeyDown: (v) => Lt(v, r, h, -1, c),
                          title: u ? "Drag to Rows or Columns to show measure names" : `Move ${te(r)}`,
                          className: "sp-field-row",
                          style: {
                            padding: "4px 8px",
                            fontSize: "12px",
                            lineHeight: 1.3,
                            fontWeight: u ? 700 : 500,
                            borderRadius: "6px",
                            border: u ? `1px dashed ${d.primary}` : "1px solid transparent",
                            background: u ? `${d.primary}12` : "transparent",
                            color: u ? d.primary : d.text,
                            display: "flex",
                            alignItems: "center",
                            gap: "8px",
                            cursor: "grab",
                            userSelect: "none",
                            minHeight: "26px",
                            whiteSpace: "nowrap",
                            overflow: "hidden"
                          },
                          children: [
                            /* @__PURE__ */ e.jsx("span", { "aria-hidden": "true", style: { display: "inline-flex", width: "14px", justifyContent: "center", color: u ? d.primary : d.textSec, flexShrink: 0 }, children: u ? /* @__PURE__ */ e.jsx($.Sigma, {}) : /* @__PURE__ */ e.jsx($.DragIndicator, {}) }),
                            /* @__PURE__ */ e.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis" }, children: c })
                          ]
                        },
                        u ? `__measure_axis__${r}` : r
                      );
                    }
                  ),
                  Pe.length > 8 && mt.length === 0 && /* @__PURE__ */ e.jsx("div", { style: { width: "100%", padding: "8px 2px", fontSize: "11px", color: d.textSec }, children: "No fields match the current search." })
                ]
              }
            )
          ] }),
          Mr.map(
            /** @param {any} [zone] @returns {any} */
            (r) => {
              const u = Ge[r.id] || [];
              return /* @__PURE__ */ e.jsxs("div", { style: { marginBottom: "20px", flexShrink: 0 }, children: [
                /* @__PURE__ */ e.jsxs("div", { style: G.sectionTitle, children: [
                  r.icon,
                  r.label
                ] }),
                r.id === "vals" && /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", padding: "0 4px 8px 4px", flexWrap: "wrap" }, children: [
                  /* @__PURE__ */ e.jsx(
                    "button",
                    {
                      type: "button",
                      onClick: Ut,
                      style: {
                        border: `1px solid ${d.primary}66`,
                        background: `${d.primary}12`,
                        color: d.primary,
                        borderRadius: "999px",
                        cursor: "pointer",
                        padding: "4px 10px",
                        fontSize: "11px",
                        fontWeight: 700
                      },
                      children: "+ Add Formula"
                    }
                  ),
                  /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: d.textSec }, children: [
                    Oe,
                    " value measure",
                    Oe === 1 ? "" : "s",
                    " available"
                  ] }),
                  ze > 0 && /* @__PURE__ */ e.jsxs("span", { style: { fontSize: "10px", color: d.textSec }, children: [
                    ze,
                    " formula",
                    ze === 1 ? "" : "s"
                  ] }),
                  /* @__PURE__ */ e.jsx(
                    ar,
                    {
                      measureAxis: E,
                      setMeasureAxis: s,
                      theme: d,
                      valueSelectStyle: be,
                      regularValueCount: Oe
                    }
                  )
                ] }),
                r.id === "rows" && i.length > 0 && /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", padding: "0 0 8px 0" }, children: [
                  { expand: !0, label: "Expand All", title: "Expand all hierarchy levels", Icon: $.ChevronDown },
                  { expand: !1, label: "Collapse All", title: "Collapse all rows", Icon: $.ChevronRight }
                ].map(({ expand: c, label: h, title: v, Icon: I }) => /* @__PURE__ */ e.jsxs(
                  "button",
                  {
                    type: "button",
                    title: v,
                    className: "sp-btn sp-btn-subtle",
                    onClick: () => Q(c),
                    style: { flex: 1, display: "inline-flex", alignItems: "center", justifyContent: "center", gap: "4px", border: `1px solid ${d.border}`, background: d.headerSubtleBg || d.background, cursor: "pointer", padding: "4px 8px", minHeight: "28px", fontSize: "11px", fontWeight: 600, color: d.text, borderRadius: d.radiusSm || "6px" },
                    children: [
                      /* @__PURE__ */ e.jsx("span", { "aria-hidden": "true", style: { display: "inline-flex", color: d.textSec }, children: /* @__PURE__ */ e.jsx(I, {}) }),
                      h
                    ]
                  },
                  h
                )) }),
                /* @__PURE__ */ e.jsx(
                  "div",
                  {
                    "data-sidebar-zone-panel": r.id,
                    style: {
                      ...Ot,
                      boxSizing: "border-box",
                      maxHeight: "280px",
                      overflow: "auto",
                      padding: `${Pt} 12px 4px ${Pt}`
                    },
                    children: /* @__PURE__ */ e.jsxs(
                      "div",
                      {
                        "data-sidebar-drop-zone": r.id,
                        role: "group",
                        tabIndex: 0,
                        "aria-label": `${r.label} drop zone`,
                        "aria-describedby": "pivot-sidebar-keyboard-dnd-help",
                        onKeyDown: (c) => _r(c, r.id),
                        onDragOver: (c) => {
                          c.target === c.currentTarget ? L(c, r.id, u.length) : (c.preventDefault(), c.dataTransfer && (c.dataTransfer.dropEffect = "move"));
                        },
                        onDrop: (c) => g(c, r.id),
                        children: [
                          u.map(
                            /** @param {any} [item] @param {any} [idx] @returns {any} */
                            (c, h) => {
                              const v = r.id === "vals" ? c.field : c, I = r.id === "vals" ? c.agg === "formula" ? c.label || "Formula" : te(c.field) : te(c), X = (r.id === "rows" || r.id === "cols") && v === je && Wt.placement !== "none";
                              return /* @__PURE__ */ e.jsxs(
                                "div",
                                {
                                  draggable: !0,
                                  "data-sidebar-field-chip": "zone",
                                  role: "button",
                                  tabIndex: 0,
                                  "aria-describedby": "pivot-sidebar-keyboard-dnd-help",
                                  "aria-grabbed": q && q.zone === r.id && q.idx === h ? "true" : "false",
                                  "aria-label": `Move ${I}`,
                                  onKeyDown: (S) => Lt(S, c, r.id, h, I),
                                  onDragStart: (S) => Y(S, c, r.id, h),
                                  onDragOver: (S) => L(S, r.id, h),
                                  onDragEnd: F,
                                  children: [
                                    r.id === "vals" && c.agg === "formula" ? /* @__PURE__ */ e.jsx(
                                      or,
                                      {
                                        item: c,
                                        idx: h,
                                        selected: c.field === Te,
                                        onSelect: Vt,
                                        onRemove: Xe,
                                        setValConfigs: y,
                                        theme: d,
                                        styles: G,
                                        dropLine: _,
                                        zoneId: r.id,
                                        valueSelectStyle: be,
                                        colFields: x,
                                        fixedSparklineValueKeySet: bt,
                                        showNotification: A,
                                        serverError: Ie && Ie[c.field] || null
                                      }
                                    ) : /* @__PURE__ */ e.jsxs("div", { style: {
                                      ...G.chip,
                                      ...r.id === "vals" ? { flexWrap: "wrap", alignItems: "flex-start" } : {}
                                    }, children: [
                                      _ && _.zone === r.id && _.idx === h && /* @__PURE__ */ e.jsx("div", { className: "sp-drop-line", style: { ...G.dropLine, top: -2 } }),
                                      /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", alignItems: "center", gap: "8px", minWidth: 0, flex: 1 }, children: [
                                        /* @__PURE__ */ e.jsx($.DragIndicator, {}),
                                        /* @__PURE__ */ e.jsx("b", { title: I, style: { fontWeight: 500, display: "block", minWidth: 0, whiteSpace: "nowrap", overflow: "hidden", textOverflow: "ellipsis" }, children: I })
                                      ] }),
                                      r.id === "vals" && // Measure controls sit on their own full-width line so the measure
                                      // name is never squeezed to a single character in a narrow sidebar.
                                      /* @__PURE__ */ e.jsxs("div", { "data-sidebar-value-controls": "true", style: { display: "flex", alignItems: "center", gap: "4px", order: 2, flex: "1 1 100%", flexWrap: "wrap", minWidth: 0, marginTop: "6px", paddingLeft: "22px" }, children: [
                                        /* @__PURE__ */ e.jsxs(ne, { size: "sm", value: c.agg, onClick: (S) => S.stopPropagation(), onChange: (S) => Ht(h, S.target.value), style: { ...be, flex: "1 1 64px", minWidth: "64px" }, title: "Aggregation", children: [
                                          /* @__PURE__ */ e.jsx("option", { value: "sum", children: "Sum" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "avg", children: "Avg" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "count", children: "Cnt" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "min", children: "Min" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "max", children: "Max" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "weighted_avg", children: "WAvg" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "array_agg", children: "Series" })
                                        ] }),
                                        Xt(c.agg) && /* @__PURE__ */ e.jsxs(ne, { size: "sm", value: c.weightField || "", onClick: (S) => S.stopPropagation(), onChange: (S) => Lr(h, S.target.value), style: { ...be, flex: "1.3 1 84px", minWidth: "84px" }, title: "Weight field", children: [
                                          /* @__PURE__ */ e.jsx("option", { value: "", disabled: !0, children: "Weight" }),
                                          re.map(
                                            /** @param {any} [fieldName] @returns {any} */
                                            (S) => /* @__PURE__ */ e.jsx("option", { value: S, children: te(S) }, S)
                                          )
                                        ] }),
                                        /* @__PURE__ */ e.jsxs(ne, { size: "sm", "aria-label": "Window calculation", value: c.windowFn || "none", onClick: (S) => S.stopPropagation(), onChange: (S) => Pr(h, S.target.value), style: { ...be, flex: "1 1 64px", minWidth: "64px" }, children: [
                                          /* @__PURE__ */ e.jsx("option", { value: "none", children: "Value" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "percent_of_row", children: "%Row" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "percent_of_col", children: "%Col" }),
                                          /* @__PURE__ */ e.jsx("option", { value: "percent_of_grand_total", children: "%Tot" })
                                        ] })
                                      ] }),
                                      /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "4px", marginLeft: "auto", alignItems: "center", order: 1, flexShrink: 0 }, children: [
                                        r.id === "filter" && /* @__PURE__ */ e.jsx("div", { onClick: (S) => Or(S, v), style: { cursor: "pointer", display: "flex", alignItems: "center", padding: "2px", borderRadius: "4px" }, children: /* @__PURE__ */ e.jsx($.Filter, {}) }),
                                        /* @__PURE__ */ e.jsx("span", { onClick: () => {
                                          if (X && typeof s == "function") {
                                            s(
                                              /** @param {any} [previous] @returns {any} */
                                              (S) => ({
                                                ...Je(S),
                                                placement: "none"
                                              })
                                            ), r.id === "rows" && l(
                                              /** @param {any} [p] @returns {any} */
                                              (S) => Array.isArray(S) ? S.filter(
                                                /** @param {any} [x] @returns {any} */
                                                (K) => K !== v
                                              ) : S
                                            ), r.id === "cols" && f(
                                              /** @param {any} [p] @returns {any} */
                                              (S) => Array.isArray(S) ? S.filter(
                                                /** @param {any} [x] @returns {any} */
                                                (K) => K !== v
                                              ) : S
                                            );
                                            return;
                                          }
                                          if (r.id === "filter") {
                                            const S = { ...pe };
                                            delete S[v], xt(S);
                                          }
                                          r.id === "rows" && l(
                                            /** @param {any} [p] @returns {any} */
                                            (S) => S.filter(
                                              /** @param {any} [x] @returns {any} */
                                              (K) => K !== v
                                            )
                                          ), r.id === "cols" && f(
                                            /** @param {any} [p] @returns {any} */
                                            (S) => S.filter(
                                              /** @param {any} [x] @returns {any} */
                                              (K) => K !== v
                                            )
                                          ), r.id === "vals" && Xe(h);
                                        }, className: "sp-chip-remove", style: { cursor: "pointer", color: "#9CA3AF", display: "flex", alignItems: "center" }, children: /* @__PURE__ */ e.jsx($.Close, {}) })
                                      ] }),
                                      r.id === "filter" && et.columnId === v && /* @__PURE__ */ e.jsx(
                                        tn,
                                        {
                                          column: { header: I, id: v },
                                          anchorEl: et.anchorEl,
                                          onClose: Nr,
                                          onFilter: (
                                            /** @param {any} [filterValue] @returns {any} */
                                            ((S) => D(v, S))
                                          ),
                                          currentFilter: pe[v],
                                          options: Nt(v),
                                          optionMeta: We && We[v],
                                          onSearchOptions: Qe ? (
                                            /** @param {any} [search] @returns {any} */
                                            ((S) => Z && Z(v, { search: S, offset: 0 }))
                                          ) : void 0,
                                          onLoadMoreOptions: Qe ? (
                                            /** @param {any} [search] @param {any} [offset] @returns {any} */
                                            ((S, K) => Z && Z(v, { search: S, offset: K }))
                                          ) : void 0,
                                          theme: d
                                        }
                                      ),
                                      r.id === "vals" && /* @__PURE__ */ e.jsx(
                                        mr,
                                        {
                                          item: c,
                                          idx: h,
                                          setValConfigs: y,
                                          theme: d,
                                          valueSelectStyle: be,
                                          colFields: x,
                                          fixedSparklineValueKeySet: bt,
                                          showNotification: A
                                        }
                                      ),
                                      _ && _.zone === r.id && _.idx === h + 1 && /* @__PURE__ */ e.jsx("div", { className: "sp-drop-line", style: { ...G.dropLine, bottom: -2 } })
                                    ] }),
                                    r.id === "filter" && pe[v] && pe[v].conditions && /* @__PURE__ */ e.jsx("div", { style: { fontSize: "10px", color: d.primary, padding: "0 8px 4px 8px", marginTop: "-4px" }, children: pe[v].conditions.map(
                                      /** @param {any} [c] @returns {any} */
                                      (S) => `${S.type}: ${S.value}${S.caseSensitive ? " (Match Case)" : ""}`
                                    ).join(` ${pe[v].operator} `) })
                                  ]
                                },
                                h
                              );
                            }
                          ),
                          u.length === 0 && /* @__PURE__ */ e.jsx("div", { style: { opacity: 0.5, fontSize: "11px", padding: "8px", textAlign: "center", pointerEvents: "none" }, children: "Drag fields here" }),
                          /* @__PURE__ */ e.jsx("div", { style: { height: 20 }, onDragOver: (c) => L(c, r.id, u.length), onDrop: (c) => g(c, r.id) })
                        ]
                      }
                    )
                  }
                )
              ] }, r.id);
            }
          ),
          n === "fields" && /* @__PURE__ */ e.jsxs("div", { "data-sidebar-modeling": "true", style: { flexShrink: 0, marginBottom: "16px", borderTop: `1px solid ${d.border}`, paddingTop: "8px" }, children: [
            /* @__PURE__ */ e.jsxs(
              "button",
              {
                type: "button",
                "aria-expanded": ht,
                "aria-controls": "pivot-sidebar-modeling",
                onClick: Fr,
                style: { ...G.sectionTitleSm, display: "flex", alignItems: "center", width: "100%", border: "none", background: "transparent", cursor: "pointer", justifyContent: "space-between", padding: "4px 2px", color: d.textSec },
                children: [
                  /* @__PURE__ */ e.jsxs("span", { style: { display: "inline-flex", alignItems: "center", gap: "6px" }, children: [
                    /* @__PURE__ */ e.jsx($.Settings, {}),
                    " Modeling",
                    Array.isArray(Se) && Se.length > 0 ? /* @__PURE__ */ e.jsx("span", { style: { fontSize: "10px", fontWeight: 700, color: d.primary, background: d.select, borderRadius: "999px", padding: "0 6px" }, children: Se.length }) : null
                  ] }),
                  /* @__PURE__ */ e.jsx("span", { "aria-hidden": "true", style: { display: "inline-flex", transform: ht ? "rotate(180deg)" : "none" }, children: /* @__PURE__ */ e.jsx($.ChevronDown, {}) })
                ]
              }
            ),
            ht ? /* @__PURE__ */ e.jsx("div", { id: "pivot-sidebar-modeling", children: /* @__PURE__ */ e.jsx(
              rr,
              {
                availableFields: z,
                customDimensions: Se,
                setCustomDimensions: Ft,
                data: fe,
                theme: d,
                showNotification: A,
                getFieldLabel: te,
                onDeleteField: It
              }
            ) }) : null
          ] })
        ] }) : /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "16px", height: "100%", overflow: "hidden" }, children: [
          /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", flexDirection: "column", gap: "10px", padding: "10px", background: d.headerSubtleBg || d.headerBg, border: `1px solid ${d.border}`, borderRadius: "10px" }, children: [
            /* @__PURE__ */ e.jsxs("div", { className: "sp-search-shell", style: { display: "flex", alignItems: "center", background: d.surfaceBg || d.background, borderRadius: "8px", padding: "7px 10px", border: `1px solid ${d.border}` }, children: [
              /* @__PURE__ */ e.jsx($.Search, {}),
              /* @__PURE__ */ e.jsx(
                "input",
                {
                  placeholder: "Search columns...",
                  value: R,
                  onChange: (r) => O(r.target.value),
                  style: {
                    border: "none",
                    background: "transparent",
                    marginLeft: "8px",
                    outline: "none",
                    width: "100%",
                    color: d.text,
                    fontSize: "13px",
                    fontWeight: 500
                  }
                }
              ),
              R && /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  className: "sp-btn sp-btn-ghost",
                  "aria-label": "Clear column search",
                  onClick: () => O(""),
                  style: {
                    cursor: "pointer",
                    display: "inline-flex",
                    alignItems: "center",
                    justifyContent: "center",
                    border: "none",
                    color: d.textSec,
                    padding: "4px",
                    borderRadius: "6px",
                    background: d.hover
                  },
                  children: /* @__PURE__ */ e.jsx($.Close, {})
                }
              )
            ] }),
            /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
              { value: "all", label: "All", Icon: $.TypeAll },
              { value: "number", label: "Numbers", Icon: $.TypeNumber },
              { value: "string", label: "Text", Icon: $.TypeText },
              { value: "date", label: "Dates", Icon: $.TypeDate }
            ].map((r) => {
              const u = a === r.value, c = r.Icon;
              return /* @__PURE__ */ e.jsxs(
                "button",
                {
                  type: "button",
                  className: `sp-btn ${u ? "sp-btn-primary" : "sp-btn-subtle"}`,
                  onClick: () => k(r.value),
                  style: {
                    padding: "6px 10px",
                    borderRadius: "8px",
                    border: `1px solid ${u ? d.primary : d.border}`,
                    background: u ? d.primary : d.surfaceBg || d.background,
                    color: u ? "#fff" : d.text,
                    cursor: "pointer",
                    fontSize: "11px",
                    fontWeight: 600,
                    display: "inline-flex",
                    alignItems: "center",
                    gap: "5px",
                    boxShadow: u ? "0 2px 6px rgba(0,0,0,0.12)" : "none"
                  },
                  children: [
                    /* @__PURE__ */ e.jsx(c, {}),
                    /* @__PURE__ */ e.jsx("span", { children: r.label })
                  ]
                },
                r.value
              );
            }) })
          ] }),
          /* @__PURE__ */ e.jsxs("div", { style: { display: "grid", gridTemplateColumns: "repeat(3, minmax(0, 1fr))", gap: "4px", padding: "0 8px" }, children: [
            /* @__PURE__ */ e.jsxs(
              "button",
              {
                type: "button",
                className: "sp-btn sp-btn-subtle",
                onClick: () => m.toggleAllColumnsVisible(!0),
                title: "Show All Columns",
                style: {
                  ...G.btn,
                  padding: "6px 4px",
                  fontSize: "11px",
                  gap: "4px",
                  minWidth: 0,
                  justifyContent: "center",
                  background: d.background,
                  fontWeight: 600,
                  boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                },
                children: [
                  /* @__PURE__ */ e.jsx($.Visibility, { style: { fontSize: "13px", flexShrink: 0 } }),
                  /* @__PURE__ */ e.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: "Show" })
                ]
              }
            ),
            /* @__PURE__ */ e.jsxs(
              "button",
              {
                type: "button",
                className: "sp-btn sp-btn-subtle",
                onClick: () => m.toggleAllColumnsVisible(!1),
                title: "Hide All Columns",
                style: {
                  ...G.btn,
                  padding: "6px 4px",
                  fontSize: "11px",
                  gap: "4px",
                  minWidth: 0,
                  justifyContent: "center",
                  background: d.background,
                  fontWeight: 600,
                  boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                },
                children: [
                  /* @__PURE__ */ e.jsx($.VisibilityOff, { style: { fontSize: "13px", flexShrink: 0 } }),
                  /* @__PURE__ */ e.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: "Hide" })
                ]
              }
            ),
            /* @__PURE__ */ e.jsxs(
              "button",
              {
                type: "button",
                className: "sp-btn sp-btn-subtle",
                onClick: () => ee(!1),
                title: "Unpin All Columns",
                style: {
                  ...G.btn,
                  padding: "6px 4px",
                  fontSize: "11px",
                  gap: "4px",
                  minWidth: 0,
                  justifyContent: "center",
                  background: d.background,
                  fontWeight: 600,
                  boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                },
                children: [
                  /* @__PURE__ */ e.jsx($.Unpin, { style: { fontSize: "13px", flexShrink: 0 } }),
                  /* @__PURE__ */ e.jsx("span", { style: { overflow: "hidden", textOverflow: "ellipsis", whiteSpace: "nowrap" }, children: "Unpin" })
                ]
              }
            )
          ] }),
          w.size > 0 && /* @__PURE__ */ e.jsxs("div", { style: {
            display: "flex",
            flexDirection: "column",
            gap: "8px",
            background: d.select || "var(--sp-select)",
            padding: "10px",
            borderRadius: "var(--sp-radius-md, 8px)",
            border: "1px solid var(--sp-border-strong, var(--sp-primary))",
            boxShadow: "var(--sp-shadow-sm, 0 2px 8px rgba(0,0,0,0.1))",
            margin: "0 8px"
          }, children: [
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", justifyContent: "space-between", alignItems: "center" }, children: [
              /* @__PURE__ */ e.jsxs("span", { style: {
                fontSize: "12px",
                fontWeight: 700,
                padding: "4px 10px",
                color: d.primary,
                background: d.background,
                borderRadius: "6px",
                boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
              }, children: [
                w.size,
                " Column",
                w.size > 1 ? "s" : "",
                " Selected"
              ] }),
              /* @__PURE__ */ e.jsx(
                "button",
                {
                  type: "button",
                  className: "sp-btn sp-btn-ghost",
                  onClick: () => B(/* @__PURE__ */ new Set()),
                  style: {
                    border: "none",
                    background: d.background,
                    cursor: "pointer",
                    display: "flex",
                    color: d.textSec,
                    padding: "4px",
                    borderRadius: "4px"
                  },
                  children: /* @__PURE__ */ e.jsx($.Close, {})
                }
              )
            ] }),
            /* @__PURE__ */ e.jsxs("div", { style: { display: "flex", gap: "6px", flexWrap: "wrap" }, children: [
              /* @__PURE__ */ e.jsxs(
                "button",
                {
                  type: "button",
                  className: "sp-btn sp-btn-subtle",
                  onClick: () => {
                    Array.from(w).forEach((r) => U(r, "left")), B(/* @__PURE__ */ new Set());
                  },
                  style: {
                    ...G.btn,
                    padding: "6px 8px",
                    fontSize: "11px",
                    background: d.background,
                    flex: 1,
                    justifyContent: "center",
                    fontWeight: 600,
                    boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                  },
                  children: [
                    /* @__PURE__ */ e.jsx($.PinLeft, {}),
                    /* @__PURE__ */ e.jsx("span", { children: "Pin Left" })
                  ]
                }
              ),
              /* @__PURE__ */ e.jsxs(
                "button",
                {
                  type: "button",
                  className: "sp-btn sp-btn-subtle",
                  onClick: () => {
                    Array.from(w).forEach((r) => U(r, !1)), B(/* @__PURE__ */ new Set());
                  },
                  style: {
                    ...G.btn,
                    padding: "6px 8px",
                    fontSize: "11px",
                    background: d.background,
                    flex: 1,
                    justifyContent: "center",
                    fontWeight: 600,
                    boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                  },
                  children: [
                    /* @__PURE__ */ e.jsx($.Unpin, {}),
                    /* @__PURE__ */ e.jsx("span", { children: "Unpin" })
                  ]
                }
              ),
              /* @__PURE__ */ e.jsxs(
                "button",
                {
                  type: "button",
                  className: "sp-btn sp-btn-subtle",
                  onClick: () => {
                    Array.from(w).forEach((r) => U(r, "right")), B(/* @__PURE__ */ new Set());
                  },
                  style: {
                    ...G.btn,
                    padding: "6px 8px",
                    fontSize: "11px",
                    background: d.background,
                    flex: 1,
                    justifyContent: "center",
                    fontWeight: 600,
                    boxShadow: "0 1px 2px rgba(0,0,0,0.05)"
                  },
                  children: [
                    /* @__PURE__ */ e.jsx($.PinRight, {}),
                    /* @__PURE__ */ e.jsx("span", { children: "Pin Right" })
                  ]
                }
              )
            ] })
          ] }),
          /* @__PURE__ */ e.jsx("div", { style: { flex: 1, overflowY: "auto", display: "flex", flexDirection: "column" }, children: (() => {
            const u = m.getAllColumns().filter(
              /** @param {any} [c] @returns {any} */
              (S) => !S.parent && S.id !== "no_data"
            ).filter(
              /** @param {any} [col] @returns {any} */
              (S) => {
                if (a === "all") return !0;
                let K = "string";
                if (j.find(
                  /** @param {any} [v] @returns {any} */
                  (oe) => S.id.includes(oe.field)
                ))
                  K = "number";
                else if (fe && fe.length > 0) {
                  const oe = fe[0];
                  let ae = oe[S.id];
                  if (ae === void 0 && S.accessorFn)
                    try {
                      ae = S.accessorFn(oe);
                    } catch {
                    }
                  typeof ae == "number" ? K = "number" : ae instanceof Date ? K = "date" : typeof ae == "string" && (!isNaN(Number(ae)) && ae.trim() !== "" ? K = "number" : !isNaN(Date.parse(ae)) && ae.includes("-") && (K = "date"));
                }
                return K === a;
              }
            ), c = u.filter(
              /** @param {any} [c] @returns {any} */
              (S) => ot(S, "left")
            ), h = u.filter(
              /** @param {any} [c] @returns {any} */
              (S) => ot(S, "right")
            ), v = u.filter(
              /** @param {any} [c] @returns {any} */
              (S) => ot(S, "unpinned")
            ), I = (S, K) => S.map(
              /** @param {any} [column] @returns {any} */
              (ie) => /* @__PURE__ */ e.jsx(
                dr,
                {
                  column: ie,
                  level: 0,
                  theme: d,
                  styles: G,
                  handlePinColumn: U,
                  colSearch: R,
                  selectedCols: w,
                  setSelectedCols: B,
                  onDrop: X,
                  sectionId: K
                },
                ie.id
              )
            ), X = (S, K, ie) => {
              let oe;
              const ae = P || { left: [], right: [] };
              if (ie) {
                const qe = K === "left" ? ae.left : K === "right" ? ae.right : null;
                if (qe) {
                  if (oe = qe.indexOf(ie), oe === -1) {
                    const kt = m.getColumn(ie);
                    if (kt && nn(kt)) {
                      const Zt = Ct(kt).find(
                        /** @param {any} [id] @returns {any} */
                        (Hr) => qe.includes(Hr)
                      );
                      Zt && (oe = qe.indexOf(Zt));
                    }
                  }
                  oe === -1 && (oe = void 0);
                }
              }
              K === "left" ? U(S, "left", oe) : K === "right" ? U(S, "right", oe) : U(S, !1);
            };
            return /* @__PURE__ */ e.jsxs(e.Fragment, { children: [
              c.length > 0 && /* @__PURE__ */ e.jsx(
                wt,
                {
                  title: "Pinned Left",
                  count: c.length,
                  theme: d,
                  styles: G,
                  sectionId: "left",
                  onDrop: X,
                  children: I(c, "left")
                }
              ),
              h.length > 0 && /* @__PURE__ */ e.jsx(
                wt,
                {
                  title: "Pinned Right",
                  count: h.length,
                  theme: d,
                  styles: G,
                  sectionId: "right",
                  onDrop: X,
                  children: I(h, "right")
                }
              ),
              /* @__PURE__ */ e.jsx(
                wt,
                {
                  title: "Columns",
                  count: v.length,
                  theme: d,
                  styles: G,
                  sectionId: "unpinned",
                  onDrop: X,
                  children: I(v, "unpinned")
                }
              )
            ] });
          })() }),
          C && C.length > 0 && /* @__PURE__ */ e.jsxs("div", { style: { padding: "8px", borderTop: `1px solid ${d.border}` }, children: [
            /* @__PURE__ */ e.jsx("div", { style: G.sectionTitle, children: "Pinning Presets" }),
            /* @__PURE__ */ e.jsx("div", { style: { display: "flex", gap: "4px", flexWrap: "wrap" }, children: C.map(
              /** @param {any} [preset] @param {any} [i] @returns {any} */
              (r, u) => /* @__PURE__ */ e.jsx(
                "button",
                {
                  onClick: () => {
                    M(r.config), A(`Applied preset: ${r.name}`);
                  },
                  style: { ...G.btn, fontSize: "11px", background: d.headerBg },
                  children: r.name
                },
                u
              )
            ) })
          ] }),
          /* @__PURE__ */ e.jsxs("div", { style: { fontSize: "11px", color: d.textSec, fontStyle: "italic", padding: "8px", background: d.headerBg, borderTop: `1px solid ${d.border}44` }, children: [
            /* @__PURE__ */ e.jsx($.Lock, { style: { verticalAlign: "middle", marginRight: "4px", opacity: 0.5 } }),
            "Drag columns or use pin icons to freeze areas."
          ] })
        ] })
      ] }),
      jt && /* @__PURE__ */ e.jsx(
        En,
        {
          item: jt,
          idx: St,
          valConfigs: j,
          setValConfigs: y,
          theme: d,
          onClose: () => De(null),
          onRemove: Xe,
          displayedColumnOptions: ve,
          availableRawFields: re,
          serverError: Ie && Ie[jt.field] || null
        }
      ),
      /* @__PURE__ */ e.jsx(
        "div",
        {
          className: "sp-resize-handle",
          onMouseDown: Wr,
          title: "Drag to resize panel",
          style: { position: "absolute", right: -2, top: 0, bottom: 0, width: "9px", cursor: "col-resize", zIndex: 10, background: "transparent", display: "flex", alignItems: "center", justifyContent: "center" },
          children: /* @__PURE__ */ e.jsx("span", { className: "sp-resize-pill", "aria-hidden": "true", style: { width: "2px", height: "100%", borderRadius: "999px", background: d.border, opacity: 0.55, pointerEvents: "none" } })
        }
      )
    ] });
  }
);
export {
  Bn as SidebarPanel
};
