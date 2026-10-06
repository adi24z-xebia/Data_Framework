"""Visual identity: the palette is the medallion itself (bronze, silver, oxide for quarantine)."""

from __future__ import annotations

import html

import streamlit as st

INK, PAPER, BRONZE, SILVER, OXIDE, MOSS, RULE = "#1F2B33", "#F4F6F7", "#9C5B2E", "#7D8A94", "#B4412F", "#3F7D5A", "#D5DCE0"

CSS = f"""
<style>
/* Fonts come from .streamlit/config.toml (theme.fontFaces), so Streamlit's icon font is untouched. */
h1 {{ letter-spacing: -0.02em; }}
h2, h3 {{ letter-spacing: -0.01em; }}
.block-container {{ max-width: 1180px; padding-top: 2.2rem; }}
.mdif-lede {{ color: #4A5A64; font-size: 1.02rem; max-width: 70ch; margin: -0.4rem 0 1.4rem 0; }}

/* the flow strip: source -> landing -> bronze -> dq -> silver / quarantine */
.mdif-flow {{ display: grid; grid-template-columns: 1fr 1fr 1fr 1fr 1.2fr; gap: 0; margin: 0.6rem 0 1.8rem 0;
  border-top: 2px solid {INK}; }}
.mdif-stage {{ padding: 0.9rem 1rem 0.8rem 0; position: relative; }}
.mdif-stage + .mdif-stage {{ padding-left: 1rem; border-left: 1px solid {RULE}; }}
.mdif-stage .k {{ font-size: 0.86rem; color: #4A5A64; }}
.mdif-stage .v {{ font-size: 2rem; font-weight: 600; line-height: 1.15; font-variant-numeric: tabular-nums; }}
.mdif-stage .s {{ font-size: 0.82rem; color: #66757F; margin-top: 0.15rem; }}
.mdif-stage .bar {{ height: 6px; margin-top: 0.55rem; border-radius: 1px; }}
.mdif-split {{ display: grid; grid-template-columns: 1fr 1fr; gap: 0.8rem; }}
@media (max-width: 760px) {{ .mdif-flow {{ grid-template-columns: 1fr 1fr; }}
  .mdif-stage + .mdif-stage {{ border-left: none; padding-left: 0; }} }}

.mdif-pill {{ display: inline-block; padding: 0.05rem 0.5rem; border-radius: 999px; font-size: 0.8rem;
  font-weight: 500; border: 1px solid currentColor; }}
</style>
"""

STATUS_COLOR = {"Succeeded": MOSS, "Running": SILVER, "Skipped": SILVER, "PartialFailure": BRONZE,
                "Failed": OXIDE, "Failed_DQ": OXIDE, "ENGINE_ERROR": OXIDE, "ok": MOSS, "failed": OXIDE,
                "Late": BRONZE}


def apply() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def header(title: str, lede: str | None = None) -> None:
    st.title(title)
    if lede:
        st.markdown(f'<p class="mdif-lede">{html.escape(lede)}</p>', unsafe_allow_html=True)


def pill(status: str) -> str:
    color = STATUS_COLOR.get(str(status), INK)
    return f'<span class="mdif-pill" style="color:{color}">{html.escape(str(status))}</span>'


def _fmt(n: int) -> str:
    return f"{n:,}"


def flow_strip(sources: int, landing: int, bronze: int, dq_checked: int, silver: int, quarantine: int) -> None:
    def stage(key: str, value: str, sub: str, color: str) -> str:
        return (f'<div class="mdif-stage"><div class="k">{key}</div><div class="v" style="color:{color}">{value}</div>'
                f'<div class="s">{sub}</div><div class="bar" style="background:{color}"></div></div>')

    total_out = max(silver + quarantine, 1)
    st.markdown(
        '<div class="mdif-flow">'
        + stage("Sources", _fmt(sources), "connections", INK)
        + stage("Landing", _fmt(landing), "rows in landing tables", "#55636C")
        + stage("Bronze", _fmt(bronze), "rows stored", BRONZE)
        + stage("Data quality", _fmt(dq_checked), "rows checked", "#55636C")
        + '<div class="mdif-stage"><div class="mdif-split">'
        + f'<div><div class="k">Silver</div><div class="v" style="color:{SILVER}">{_fmt(silver)}</div>'
          f'<div class="s">{round(100 * silver / total_out)}% passed</div></div>'
        + f'<div><div class="k">Quarantine</div><div class="v" style="color:{OXIDE}">{_fmt(quarantine)}</div>'
          f'<div class="s">rows held back</div></div>'
        + f'</div><div class="bar" style="background:linear-gradient(90deg,{SILVER} {100 * silver / total_out}%,'
          f'{OXIDE} {100 * silver / total_out}%)"></div></div>'
        + "</div>", unsafe_allow_html=True)


def columns(**labels: str) -> dict:
    """st.dataframe column_config that only renames columns (keeps their types)."""
    return {k: st.column_config.Column(v) for k, v in labels.items()}


BATCH_COLUMNS = dict(batch_id="Batch", started_at="Started", ended_at="Ended", load_group_code="Load group",
                     load_mode="Mode", status="Status", triggered_by="Started by", duration_sec="Seconds",
                     datasets_total="Datasets", datasets_succeeded="Succeeded", datasets_failed="Failed",
                     datasets_failed_dq="Failed DQ", datasets_skipped="Skipped")
