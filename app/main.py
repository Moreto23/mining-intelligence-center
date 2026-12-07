"""Operational Streamlit dashboard backed exclusively by SQLite data."""

from __future__ import annotations

from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st

try:
    from app.mqtt_client import build_test_alert_payload, send_alert_to_n8n
    from app.artificial_intelligence import MODEL, THRESHOLDS, analyze_confirmed_anomalies, detect_anomalies
    from app.database import (ACTIVE_STATUSES, ALLOWED_STATUSES, RECOVERY_READINGS, add_incident_action,
                              get_all_incidents, get_all_readings, get_dashboard_summary,
                              get_incident, get_incident_actions, get_incident_recovery,
                              initialize_database,
                              update_incident_status)
except ModuleNotFoundError:
    from mqtt_client import build_test_alert_payload, send_alert_to_n8n
    from artificial_intelligence import MODEL, THRESHOLDS, analyze_confirmed_anomalies, detect_anomalies
    from database import (ACTIVE_STATUSES, ALLOWED_STATUSES, RECOVERY_READINGS, add_incident_action,
                          get_all_incidents, get_all_readings, get_dashboard_summary,
                          get_incident, get_incident_actions, get_incident_recovery,
                          initialize_database,
                          update_incident_status)

@st.cache_resource
def _initialize_schema() -> None:
    initialize_database()


_initialize_schema()

st.set_page_config(page_title="MINING INTELLIGENCE CENTER",
                   layout="wide", initial_sidebar_state="expanded")

COLORS = {
    "background": "#F4F7FB", "panel": "#FFFFFF", "panel_secondary": "#F1F5F9",
    "blue": "#2563EB", "petrol": "#164E63", "text": "#172B4D", "muted": "#64748B",
    "border": "#E2E8F0", "normal": "#16A34A", "warning": "#D97706",
    "high": "#EA580C", "critical": "#DC2626",
}
SEVERITY_COLORS = {"Baja": COLORS["normal"], "Media": COLORS["warning"],
                   "Alta": COLORS["high"], "Crítica": COLORS["critical"]}
STATUS_COLORS = {"Pendiente": COLORS["critical"], "En revisión": COLORS["warning"],
                 "En atención": COLORS["blue"], "Resuelta": COLORS["normal"]}

st.markdown("""<style>
    :root { --mic-bg:#F4F7FB; --mic-panel:#FFFFFF; --mic-panel-2:#F1F5F9;
      --mic-blue:#2563EB; --mic-text:#172B4D; --mic-muted:#64748B; --mic-border:#E2E8F0; }
    .stApp { background:var(--mic-bg); color:var(--mic-text); }
    [data-testid="stHeader"] { background:rgba(244,247,251,.96); }
    [data-testid="stSidebar"] { background:#FFFFFF; border-right:1px solid var(--mic-border); }
    [data-testid="stSidebar"] * { color:var(--mic-text); }
    [data-testid="stSidebar"] [data-testid="stRadio"] label { padding:8px 10px; border-radius:8px; }
    [data-testid="stSidebar"] [data-testid="stRadio"] label:hover { background:#EFF6FF; }
    .block-container { max-width:1600px; padding-top:1.5rem; padding-bottom:3rem; }
    h1,h2,h3 { color:var(--mic-text); letter-spacing:-.02em; }
    p, label, [data-testid="stCaption"] { color:var(--mic-muted); }
    div[data-testid="stMetric"] { background:var(--mic-panel); border:1px solid var(--mic-border);
      padding:14px 16px; border-radius:10px; }
    div[data-testid="stMetricLabel"] { color:var(--mic-muted); }
    div[data-testid="stMetricValue"] { color:var(--mic-text); }
    [data-testid="stDataFrame"] { border:1px solid var(--mic-border); border-radius:9px; }
    [data-testid="stPlotlyChart"] { background:var(--mic-panel); border:1px solid var(--mic-border); border-radius:10px; }
    [data-testid="stVerticalBlockBorderWrapper"] { background:var(--mic-panel); border-color:var(--mic-border); border-radius:10px; }
    [data-testid="stTextInput"] input, [data-testid="stNumberInput"] input,
    [data-testid="stDateInput"] input, [data-testid="stSelectbox"] [role="combobox"],
    [data-testid="stMultiSelect"] [role="combobox"] { background:#FFFFFF !important; color:var(--mic-text) !important; border-color:var(--mic-border) !important; }
    [data-testid="stSelectbox"] [data-baseweb="select"] > div,
    [data-testid="stMultiSelect"] [data-baseweb="select"] > div { background:#FFFFFF !important; color:var(--mic-text) !important; border-color:var(--mic-border) !important; }
    [data-baseweb="popover"], [data-baseweb="menu"], [role="listbox"] { background:#FFFFFF !important; color:var(--mic-text) !important; }
    [role="option"] { background:#FFFFFF !important; color:var(--mic-text) !important; }
    [role="option"]:hover { background:#EFF6FF !important; }
    [data-testid="stPopover"] button, [data-testid="stForm"] button,
    [data-testid="stButton"] button { border-color:var(--mic-border); color:var(--mic-text); }
    [data-testid="stSelectboxVirtualDropdown"] { background:#FFFFFF; color:var(--mic-text); }
    .mic-brand { padding:8px 0 20px; }
    .mic-brand-title { color:var(--mic-text); font-weight:750; font-size:1.05rem; letter-spacing:.05em; }
    .mic-brand-sub { color:var(--mic-muted); font-size:.72rem; letter-spacing:.16em; text-transform:uppercase; margin-top:5px; }
    .mic-eyebrow { color:var(--mic-blue); font-size:.72rem; font-weight:700; letter-spacing:.14em; text-transform:uppercase; }
    .mic-panel { background:var(--mic-panel); border:1px solid var(--mic-border); border-radius:10px; padding:16px 18px; }
    .mic-status { display:inline-block; border:1px solid var(--mic-border); color:var(--mic-muted); border-radius:99px; padding:4px 9px; font-size:.72rem; }
    .mic-dot { display:inline-block; width:8px; height:8px; border-radius:50%; background:#16A34A; margin-right:7px; }
    .mic-note { color:var(--mic-muted); font-size:.82rem; }
    button[kind="primary"] { background:var(--mic-blue); border-color:var(--mic-blue); color:#FFFFFF; }
    [data-testid="stAlert"] { border-radius:9px; }
</style>""", unsafe_allow_html=True)

st.sidebar.markdown("""<div class="mic-brand"><div class="mic-brand-title">MINING INTELLIGENCE<br>CENTER</div>
<div class="mic-brand-sub">Operational Control System</div></div>""", unsafe_allow_html=True)
nav_options = ["▦  Dashboard general", "⌁  Monitoreo IoT", "⚑  Gestión de incidencias",
               "✦  Inteligencia artificial", "▤  Historial y estadísticas"]
nav_options.append("QA  Pruebas de severidad")
nav_choice = st.sidebar.radio("Módulos", nav_options, label_visibility="collapsed")
section = nav_choice.split("  ", 1)[1]
st.sidebar.divider()
auto_refresh = st.sidebar.toggle("Actualizar cada 10 s", value=True)
st.sidebar.caption("Persistencia · SQLite")
st.sidebar.caption("MQTT · estado no expuesto")


def _load_data() -> tuple[pd.DataFrame, pd.DataFrame]:
    readings = pd.DataFrame(get_all_readings(limit=5000))
    incidents = pd.DataFrame(get_all_incidents())
    if not readings.empty:
        readings["timestamp"] = pd.to_datetime(readings["timestamp"], errors="coerce", utc=True)
    if not incidents.empty:
        for field in ("detected_at", "resolved_at"):
            incidents[field] = pd.to_datetime(incidents[field], errors="coerce", utc=True)
    return readings, incidents


def _filter_period(frame: pd.DataFrame, column: str, key: str) -> pd.DataFrame:
    """Add a bounded date picker and filter an already loaded dataframe."""
    if frame.empty or column not in frame:
        return frame
    valid_dates = frame[column].dropna()
    if valid_dates.empty:
        return frame
    minimum, maximum = valid_dates.min().date(), valid_dates.max().date()
    selected = st.date_input("Periodo de consulta", value=(minimum, maximum),
                             min_value=minimum, max_value=maximum, key=key)
    if isinstance(selected, (tuple, list)):
        start = selected[0] if selected else minimum
        end = selected[1] if len(selected) > 1 else maximum
    else:
        start, end = selected, maximum
    dates = frame[column].dt.date
    return frame[dates.between(start, end)].copy()


def _style_figure(figure, height: int = 310):
    figure.update_layout(
        template="plotly_white", paper_bgcolor=COLORS["panel"], plot_bgcolor=COLORS["panel"],
        font={"family": "Inter, Segoe UI, sans-serif", "color": COLORS["text"], "size": 12},
        legend={"title": "", "orientation": "h", "y": 1.12, "x": 0},
        margin={"t": 55, "b": 22, "l": 24, "r": 18}, height=height,
        hoverlabel={"bgcolor": COLORS["panel_secondary"], "font_color": COLORS["text"]},
    )
    figure.update_xaxes(showgrid=True, gridcolor=COLORS["border"], zeroline=False, color=COLORS["muted"])
    figure.update_yaxes(showgrid=True, gridcolor=COLORS["border"], zeroline=False, color=COLORS["muted"])
    return figure


def _sensor_chart(frame: pd.DataFrame, variable: str, label: str, unit: str,
                  equipment_column: str = "equipment_id", max_points: int = 2000):
    chart_data = frame.sort_values("timestamp").tail(max_points)
    figure = px.line(chart_data, x="timestamp", y=variable,
                     color=equipment_column if chart_data[equipment_column].nunique() > 1 else None,
                     color_discrete_sequence=[COLORS["blue"], COLORS["petrol"], COLORS["normal"], COLORS["warning"], COLORS["high"], COLORS["critical"]],
                     title=label, markers=False, labels={"timestamp": "Fecha y hora", variable: unit,
                                                         "equipment_id": "Equipo"})
    figure.update_yaxes(title_text=unit)
    return _style_figure(figure)


def _render_readings_table(frame: pd.DataFrame, key: str) -> None:
    display = frame.sort_values("timestamp", ascending=False).copy()
    columns = ["equipment_id", "temperature", "vibration", "pressure", "timestamp"]
    if "operational_status" in display.columns:
        columns.insert(1, "operational_status")
    st.dataframe(
        display[columns],
        width="stretch", hide_index=True, key=key,
        column_config={
            "equipment_id": st.column_config.TextColumn("Equipo", width="medium"),
            "operational_status": st.column_config.TextColumn("Estado operativo", width="medium"),
            "temperature": st.column_config.NumberColumn("Temperatura (°C)", format="%.2f", width="medium"),
            "vibration": st.column_config.NumberColumn("Vibración (mm/s)", format="%.2f", width="medium"),
            "pressure": st.column_config.NumberColumn("Presión (bar)", format="%.2f", width="medium"),
            "timestamp": st.column_config.DatetimeColumn("Última lectura", format="DD/MM/YYYY HH:mm:ss", width="medium"),
        },
    )


@st.fragment(run_every="10s" if auto_refresh else None)
def _render_dashboard() -> None:
    readings_df, incidents_df = _load_data()
    summary = get_dashboard_summary()
    refreshed = datetime.now().astimezone()

    header_left, header_mid, header_right = st.columns([2.5, 1.2, 1.2])
    with header_left:
        st.markdown('<div class="mic-eyebrow">Operational Control System</div>', unsafe_allow_html=True)
        st.title("MINING INTELLIGENCE CENTER")
        st.caption("Supervisión operativa de activos y gestión de incidencias")
    with header_mid:
        st.markdown("<div class='mic-panel'><span class='mic-dot'></span><b>SQLite disponible</b><br>Datos consultados correctamente</div>", unsafe_allow_html=True)
        st.caption(f"Actualizado: {refreshed.strftime('%d/%m/%Y %H:%M:%S %Z')}")
    with header_right:
        st.markdown("<div class='mic-panel'><span class='mic-status'>MQTT · estado no expuesto</span><br><br><span class='mic-note'>El dashboard no recibe estado de conexión del broker.</span></div>", unsafe_allow_html=True)

    active_incidents = incidents_df[incidents_df["status"].isin(ACTIVE_STATUSES)] if not incidents_df.empty else incidents_df
    equipment_options = sorted(readings_df["equipment_id"].dropna().unique().tolist()) if not readings_df.empty else []

    if section == "Dashboard general":
        kpis = st.columns(5)
        kpis[0].metric("Equipos monitoreados", summary["equipment"])
        kpis[1].metric("Mediciones registradas", summary["readings"])
        kpis[2].metric("Incidencias activas", summary["active"])
        kpis[3].metric("Críticas activas", summary["critical"])
        kpis[4].metric("Incidencias resueltas", summary["resolved"])

        st.subheader("Estado de equipos")
        if readings_df.empty:
            st.info("No hay mediciones almacenadas. Inicia el receptor y el simulador MQTT.")
        else:
            latest = readings_df.sort_values(["timestamp", "id"], ascending=False).drop_duplicates("equipment_id")
            columns = st.columns(2)
            active_map = {equipment: group.to_dict("records")
                          for equipment, group in active_incidents.groupby("equipment_id")} if not active_incidents.empty else {}
            for index, row in enumerate(latest.to_dict("records")):
                asset_incidents = active_map.get(row["equipment_id"], [])
                anomalies = detect_anomalies(row["temperature"], row["vibration"], row["pressure"])
                with columns[index % 2]:
                    with st.container(border=True):
                        status_text = "Incidencia activa" if asset_incidents else (
                            "Lectura fuera de umbral" if anomalies else "Sin incidencia activa")
                        st.markdown(f"#### {row['equipment_id']}")
                        st.caption(status_text)
                        values = st.columns(3)
                        values[0].metric("Temperatura", f"{row['temperature']:.2f} °C")
                        values[1].metric("Vibración", f"{row['vibration']:.2f} mm/s")
                        values[2].metric("Presión", f"{row['pressure']:.2f} bar")
                        st.caption(f"Última lectura almacenada · {row['timestamp']}")
                        if asset_incidents:
                            st.markdown("**Incidencias:** " + " · ".join(
                                f"{item['variable']} / {item['severity']}" for item in asset_incidents))
                        elif anomalies:
                            st.warning("La lectura supera un umbral; no hay una incidencia activa almacenada para este equipo.")
            st.subheader("Tendencias operativas")
            trend_equipment = st.selectbox("Equipo para tendencias", equipment_options, key="overview_equipment")
            trend_df = readings_df[readings_df["equipment_id"] == trend_equipment]
            date_col, _, _ = st.columns([1, 1, 1])
            with date_col:
                trend_df = _filter_period(trend_df, "timestamp", "overview_period")
            charts = st.columns(3)
            for column, variable, label, unit in zip(charts,
                    ("temperature", "vibration", "pressure"),
                    ("Temperatura", "Vibración", "Presión"), ("°C", "mm/s", "bar")):
                with column:
                    if not trend_df.empty:
                        st.plotly_chart(_sensor_chart(trend_df, variable, label, unit), width="stretch",
                                        config={"displaylogo": False, "responsive": True})
        st.subheader("Actividad reciente")
        if incidents_df.empty:
            st.caption("Aún no hay incidencias registradas.")
        else:
            recent = incidents_df.sort_values("detected_at", ascending=False).head(8)
            st.dataframe(recent[["equipment_id", "variable", "value", "unit", "severity", "status", "detected_at"]],
                         width="stretch", hide_index=True,
                         column_config={"equipment_id": st.column_config.TextColumn("Equipo", width="medium"),
                                        "value": st.column_config.NumberColumn("Valor", format="%.2f"),
                                        "severity": st.column_config.TextColumn("Severidad", width="small"),
                                        "detected_at": st.column_config.DatetimeColumn("Detectada", format="DD/MM/YYYY HH:mm:ss")})

    elif section == "Monitoreo IoT":
        st.subheader("Monitoreo IoT")
        st.markdown('<p class="mic-note">Activos detectados dinámicamente desde <code>sensor_readings</code>. No se asignan nombres que no existan en SQLite.</p>', unsafe_allow_html=True)
        if readings_df.empty:
            st.info("No hay lecturas disponibles.")
        else:
            filter_col, period_col = st.columns([1, 2])
            with filter_col:
                equipment_filter = st.selectbox("Equipo", ["Todos", *equipment_options], key="iot_equipment")
            view_df = readings_df if equipment_filter == "Todos" else readings_df[readings_df["equipment_id"] == equipment_filter]
            with period_col:
                view_df = _filter_period(view_df, "timestamp", "iot_period")
            if view_df.empty:
                st.info("No hay mediciones dentro del periodo seleccionado.")
            else:
                latest = view_df.sort_values(["timestamp", "id"], ascending=False).drop_duplicates("equipment_id")
                active_equipment = set(active_incidents["equipment_id"]) if not active_incidents.empty else set()

                def operational_status(row):
                    has_anomaly = bool(detect_anomalies(row["temperature"], row["vibration"], row["pressure"]))
                    if row["equipment_id"] in active_equipment:
                        return "Incidencia activa" if has_anomaly else "Recuperación en curso"
                    return "Lectura fuera de umbral" if has_anomaly else "En rango"

                latest["operational_status"] = latest.apply(operational_status, axis=1)
                _render_readings_table(latest, "iot_latest_readings")
                st.caption("Valores completos con sus unidades · la ventana disponible contiene hasta las últimas 5.000 lecturas consultadas.")
                chart_equipment = st.selectbox("Equipo para gráfico", ["Todos", *equipment_options], key="iot_chart_equipment")
                chart_df = view_df if chart_equipment == "Todos" else view_df[view_df["equipment_id"] == chart_equipment]
                chart_cols = st.columns(3)
                for column, variable, label, unit, threshold in zip(
                        chart_cols, ("temperature", "vibration", "pressure"),
                        ("Temperatura", "Vibración", "Presión"), ("°C", "mm/s", "bar"),
                        (THRESHOLDS["temperature_max"], THRESHOLDS["vibration_max"], THRESHOLDS["pressure_min"])):
                    with column:
                        figure = _sensor_chart(chart_df, variable, label, unit)
                        if variable != "pressure":
                            figure.add_hline(y=threshold, line_dash="dot", line_color=COLORS["warning"],
                                             annotation_text=f"Umbral de demostración: {threshold} {unit}")
                        else:
                            figure.add_hline(y=threshold, line_dash="dot", line_color=COLORS["warning"],
                                             annotation_text=f"Mínimo {threshold} bar")
                            figure.add_hline(y=THRESHOLDS["pressure_max"], line_dash="dot",
                                             line_color=COLORS["warning"],
                                             annotation_text=f"Máximo {THRESHOLDS['pressure_max']} bar")
                        st.plotly_chart(figure, width="stretch", config={"displaylogo": False, "responsive": True})

    elif section == "Gestión de incidencias":
        st.subheader("Gestión de incidencias")
        incident_kpis = st.columns(4)
        incident_kpis[0].metric("Activas", len(active_incidents))
        incident_kpis[1].metric("Pendientes", int((incidents_df["status"] == "Pendiente").sum()) if not incidents_df.empty else 0)
        incident_kpis[2].metric("Críticas", int(((incidents_df["severity"] == "Crítica") & incidents_df["status"].isin(ACTIVE_STATUSES)).sum()) if not incidents_df.empty else 0)
        incident_kpis[3].metric("Resueltas", int((incidents_df["status"] == "Resuelta").sum()) if not incidents_df.empty else 0)
        if incidents_df.empty:
            st.info("No hay incidencias registradas.")
        else:
            f1, f2, f3, f4 = st.columns(4)
            equipment_filter = f1.selectbox("Equipo", ["Todos", *sorted(incidents_df["equipment_id"].unique())], key="incident_equipment")
            severity_filter = f2.selectbox("Severidad", ["Todos", "Baja", "Media", "Alta", "Crítica"], key="incident_severity")
            variable_filter = f3.selectbox("Variable", ["Todos", *sorted(incidents_df["variable"].unique())], key="incident_variable")
            status_filter = f4.selectbox("Estado", ["Todos", *ALLOWED_STATUSES], key="incident_status")
            filtered = incidents_df.copy()
            for field, selected_value in (("equipment_id", equipment_filter), ("severity", severity_filter),
                                          ("variable", variable_filter), ("status", status_filter)):
                if selected_value != "Todos":
                    filtered = filtered[filtered[field] == selected_value]
            filtered = _filter_period(filtered, "detected_at", "incident_period")
            if filtered.empty:
                st.info("No hay incidencias para esos filtros.")
            else:
                st.dataframe(filtered[["id", "equipment_id", "variable", "value", "unit", "threshold", "severity", "status", "detected_at", "resolved_at"]],
                             width="stretch", hide_index=True,
                             column_config={"value": st.column_config.NumberColumn("Valor", format="%.2f"),
                                            "threshold": st.column_config.NumberColumn("Umbral", format="%.2f"),
                                            "detected_at": st.column_config.DatetimeColumn("Detectada", format="DD/MM/YYYY HH:mm:ss"),
                                            "resolved_at": st.column_config.DatetimeColumn("Resuelta", format="DD/MM/YYYY HH:mm:ss")})
                labels = {row["id"]: f"#{row['id']} · {row['equipment_id']} · {row['variable']} · {row['severity']}"
                          for row in filtered.to_dict("records")}
                selected_id = st.selectbox("Detalle de incidencia", list(labels), format_func=labels.get, key="incident_detail")
                incident = get_incident(selected_id)
                recovery = get_incident_recovery(selected_id)
                incident_analysis_key = f"incident_ai_result_{selected_id}"
                details_col, action_col = st.columns([1, 1.4])
                with details_col:
                    st.markdown(f"### {incident['equipment_id']} · {incident['variable']}")
                    st.metric("Severidad asignada por Python", incident["severity"])
                    st.write(f"**Condición:** {incident['condition']}")
                    st.write(f"**Valor medido:** {incident['value']:.2f} {incident['unit']}")
                    st.write(f"**Umbral configurado:** {incident['threshold']:.2f} {incident['unit']}")
                    st.write(f"**Estado:** {incident['status']}")
                    st.caption(f"Recuperación actual: {recovery} / {RECOVERY_READINGS} lecturas normales consecutivas")
                    if st.button("Analizar con IA", type="primary", key=f"analyze_incident_{selected_id}"):
                        incident_anomaly = {
                            "variable": incident["variable"],
                            "value": incident["value"],
                            "unit": incident["unit"],
                            "threshold": incident["threshold"],
                            "condition": incident["condition"],
                            "severity": incident["severity"],
                        }
                        reading_data = None
                        incident_reading_id = incident.get("reading_id")
                        if incident_reading_id is not None and not pd.isna(incident_reading_id):
                            matched_reading = readings_df[readings_df["id"] == incident_reading_id]
                            if not matched_reading.empty:
                                reading_data = matched_reading.iloc[0].to_dict()
                        with st.spinner(f"Consultando Ollama ({MODEL})..."):
                            try:
                                analysis = analyze_confirmed_anomalies(
                                    incident["equipment_id"], [incident_anomaly], reading_data,
                                )
                            except Exception as error:
                                analysis = f"Análisis de IA no disponible ({type(error).__name__}): {error}"
                        st.session_state[incident_analysis_key] = analysis
                    if incident_analysis_key in st.session_state:
                        analysis = st.session_state[incident_analysis_key]
                        if "Análisis de IA no disponible" in analysis:
                            st.warning(analysis)
                        else:
                            st.markdown("#### Análisis técnico generado por IA")
                            st.markdown(analysis)
                    next_status = st.selectbox("Actualizar estado", ALLOWED_STATUSES,
                                               index=ALLOWED_STATUSES.index(incident["status"]), key=f"status_{selected_id}")
                    if st.button("Guardar estado", key=f"save_status_{selected_id}"):
                        update_incident_status(selected_id, next_status)
                        st.rerun()
                with action_col:
                    st.markdown("#### Acciones de mantenimiento")
                    with st.form(f"action_{selected_id}", clear_on_submit=True):
                        action = st.text_input("Acción realizada")
                        observations = st.text_area("Observaciones")
                        responsible = st.text_input("Responsable")
                        save_action = st.form_submit_button("Registrar acción")
                    if save_action:
                        try:
                            add_incident_action(selected_id, action, observations or None, responsible or None)
                            st.success("Acción registrada en SQLite.")
                            st.rerun()
                        except ValueError as error:
                            st.error(str(error))
                    actions = get_incident_actions(selected_id)
                    if actions:
                        st.dataframe(pd.DataFrame(actions), width="stretch", hide_index=True)
                    else:
                        st.caption("Sin acciones registradas para esta incidencia.")

    elif section == "Inteligencia artificial":
        st.subheader("An\u00e1lisis t\u00e9cnico asistido por Ollama")
        st.markdown('<p class="mic-note">Selecciona lecturas reales de SQLite. La anomal\u00eda y severidad proceden de Python; Ollama genera una explicaci\u00f3n que no altera incidencias ni notificaciones.</p>', unsafe_allow_html=True)
        if readings_df.empty:
            st.info("No hay lecturas reales almacenadas para analizar.")
        else:
            historical_df = pd.DataFrame(get_all_readings())
            if not historical_df.empty:
                historical_df["timestamp"] = pd.to_datetime(historical_df["timestamp"], errors="coerce", utc=True)
            historical_equipment_options = sorted(historical_df["equipment_id"].dropna().unique().tolist())
            equipment = st.selectbox("Equipo", historical_equipment_options, key="ai_equipment")
            equipment_df = historical_df[historical_df["equipment_id"] == equipment].sort_values(["timestamp", "id"], ascending=False)
            incident_map: dict[int, list[dict]] = {}
            if not incidents_df.empty and "reading_id" in incidents_df:
                linked = incidents_df[incidents_df["reading_id"].notna()]
                for incident in linked.to_dict("records"):
                    incident_map.setdefault(int(incident["reading_id"]), []).append(incident)
            demonstration = st.checkbox("Demostraci\u00f3n de inteligencia artificial", key="ai_demonstration")
            candidates = equipment_df[equipment_df["id"].isin(incident_map)] if demonstration else equipment_df
            if demonstration:
                st.caption("Modo demostraci\u00f3n: anomal\u00edas reales registradas en SQLite, incluidas incidencias resueltas.")
            if candidates.empty:
                st.info("Este equipo no tiene anomal\u00edas hist\u00f3ricas vinculadas a incidencias. Desactiva el modo demostraci\u00f3n para consultar lecturas normales.")
            else:
                def reading_label(row):
                    confirmed = incident_map.get(int(row["id"]), [])
                    if confirmed:
                        label = " · ANOMALÍA CONFIRMADA · " + ", ".join(f"{item['variable']} ({item['severity']})" for item in confirmed)
                    elif detect_anomalies(row["temperature"], row["vibration"], row["pressure"]):
                        label = " · FUERA DE UMBRAL · sin incidencia histórica vinculada"
                    else:
                        label = " · Lectura normal"
                    return f"#{row['id']}{label} · {row['timestamp']} · {row['temperature']:.2f} °C / {row['vibration']:.2f} mm/s / {row['pressure']:.2f} bar"
                reading = st.selectbox("Lectura histórica almacenada", candidates.to_dict("records"),
                                       format_func=reading_label, key="ai_reading")
                anomalies = [{
                    "variable": item["variable"], "value": item["value"], "unit": item["unit"],
                    "threshold": item["threshold"], "condition": item["condition"],
                    "severity": item["severity"],
                } for item in incident_map.get(int(reading["id"]), [])]
                left, right = st.columns([1, 1.5])
                with left:
                    st.markdown("#### Datos reales almacenados en SQLite")
                    st.write(f"**Activo:** {equipment}")
                    st.write(f"**Lectura:** {reading['timestamp']} · ID {reading['id']}")
                    st.metric("Temperatura", f"{reading['temperature']:.2f} °C")
                    st.metric("Vibración", f"{reading['vibration']:.2f} mm/s")
                    st.metric("Presión", f"{reading['pressure']:.2f} bar")
                    if anomalies:
                        st.success("Anomalía confirmada por Python y vinculada a una incidencia histórica.")
                        st.dataframe(pd.DataFrame(anomalies)[["variable", "value", "unit", "threshold", "severity"]],
                                     width="stretch", hide_index=True,
                                     column_config={"value": st.column_config.NumberColumn("Valor real", format="%.2f"),
                                                    "threshold": st.column_config.NumberColumn("Umbral Python", format="%.2f"),
                                                    "severity": st.column_config.TextColumn("Severidad original de Python")})
                    else:
                        current_anomalies = detect_anomalies(reading["temperature"], reading["vibration"], reading["pressure"])
                        if current_anomalies:
                            st.warning("Fuera de umbral con reglas actuales, pero sin incidencia histórica vinculada. No se presenta como confirmada ni recibe severidad histórica.")
                        else:
                            st.info("Lectura normal: no cumple condiciones para un diagnóstico de anomalía y no tiene severidad asignada.")
                with right:
                    st.markdown("#### Análisis generado por IA")
                    reading_analysis_key = f"reading_ai_result_{reading['id']}"
                    if anomalies and st.button("Analizar con IA", type="primary", key="generate_ai"):
                        with st.spinner(f"Consultando Ollama ({MODEL})..."):
                            try:
                                result = analyze_confirmed_anomalies(equipment, anomalies, reading)
                            except Exception as error:
                                result = f"Análisis de IA no disponible ({type(error).__name__}): {error}"
                        st.session_state[reading_analysis_key] = result
                    if anomalies and reading_analysis_key in st.session_state:
                        result = st.session_state[reading_analysis_key]
                        st.markdown('<div class="mic-panel">Interpretación generada por IA. Las mediciones, la condición y la severidad mostradas son datos originales confirmados por Python.</div>', unsafe_allow_html=True)
                        st.markdown(result)
                    elif not anomalies:
                        st.info("La lectura seleccionada no admite un diagnóstico de anomalía.")
                    else:
                        st.info("El análisis se solicita al presionar el botón. La consulta no crea incidencias ni alertas.")
    elif section == "Pruebas de severidad":
        st.subheader("Pruebas de severidad")
        st.markdown(
            "Env\u00eda un payload de prueba al webhook configurado de n8n. "
            "La solicitud no crea incidencias, lecturas ni notificaciones operativas."
        )
        severity = st.selectbox(
            "Severidad", ["Baja", "Media", "Alta", "Cr\u00edtica"], key="test_alert_severity"
        )
        equipment = st.selectbox(
            "Equipo", ["MOTOR-001", "COMPRESOR-001", "BOMBA-001"],
            key="test_alert_equipment",
        )
        if severity == "Baja":
            st.info("Las alertas Bajas se conservan en el sistema real, pero no generan notificaci\u00f3n a Telegram.")
        if st.button("Enviar alerta de prueba", type="primary", key="send_test_alert"):
            if severity == "Baja":
                st.info("Prueba Baja suprimida: no se envi\u00f3 al webhook y no generar\u00e1 notificaci\u00f3n a Telegram.")
            else:
                try:
                    test_payload = build_test_alert_payload(equipment, severity)
                    accepted, detail, _retryable = send_alert_to_n8n(test_payload)
                    with st.expander("Payload enviado a n8n"):
                        st.json(test_payload)
                    if accepted:
                        st.success(f"n8n acept\u00f3 la solicitud. {detail}")
                        st.warning(
                            "La aceptaci\u00f3n HTTP no confirma que n8n haya ejecutado la rama ni que Telegram "
                            "haya entregado el mensaje. Verifica la ejecuci\u00f3n del workflow."
                        )
                    else:
                        st.error(f"n8n rechaz\u00f3 o no recibi\u00f3 la solicitud: {detail}")
                except Exception as error:
                    st.error(f"No se pudo enviar la alerta de prueba ({type(error).__name__}): {error}")
    else:
        st.subheader("Historial y estadísticas")
        history_equipment = "Todos"
        if readings_df.empty:
            st.info("No hay lecturas históricas almacenadas.")
        else:
            f1, f2 = st.columns([1, 2])
            history_equipment = f1.selectbox("Equipo", ["Todos", *equipment_options], key="history_equipment")
            history_df = readings_df if history_equipment == "Todos" else readings_df[readings_df["equipment_id"] == history_equipment]
            with f2:
                history_df = _filter_period(history_df, "timestamp", "history_period")
            st.caption("Tendencias calculadas con la ventana disponible de hasta 5.000 lecturas recientes.")
            plot_cols = st.columns(3)
            for column, variable, label, unit in zip(
                    plot_cols, ("temperature", "vibration", "pressure"),
                    ("Temperatura", "Vibración", "Presión"), ("°C", "mm/s", "bar")):
                with column:
                    st.plotly_chart(_sensor_chart(history_df, variable, label, unit), width="stretch",
                                    config={"displaylogo": False, "responsive": True})
            _render_readings_table(history_df.head(100), "history_readings")
        if incidents_df.empty:
            st.info("No hay incidencias para generar estadísticas.")
        else:
            history_incidents = incidents_df
            if history_equipment != "Todos":
                history_incidents = history_incidents[history_incidents["equipment_id"] == history_equipment]
            history_incidents = _filter_period(history_incidents, "detected_at", "history_incident_period")
            st.markdown("#### Distribución de incidencias")
            c1, c2 = st.columns(2)
            with c1:
                severity_fig = px.histogram(history_incidents, x="severity", color="severity",
                                            category_orders={"severity": ["Baja", "Media", "Alta", "Crítica"]},
                                            color_discrete_map=SEVERITY_COLORS, title="Incidencias por severidad")
                st.plotly_chart(_style_figure(severity_fig), width="stretch")
            with c2:
                status_fig = px.histogram(history_incidents, x="status", color="status",
                                          color_discrete_map=STATUS_COLORS, title="Incidencias por estado")
                st.plotly_chart(_style_figure(status_fig), width="stretch")
            c3, c4 = st.columns(2)
            with c3:
                equipment_fig = px.histogram(history_incidents, x="equipment_id", color="severity",
                                             color_discrete_map=SEVERITY_COLORS, title="Incidencias por equipo")
                st.plotly_chart(_style_figure(equipment_fig), width="stretch")
            with c4:
                dated = history_incidents.dropna(subset=["detected_at"]).copy()
                if not dated.empty:
                    dated["fecha"] = dated["detected_at"].dt.date
                    by_day = dated.groupby(["fecha", "severity"], as_index=False).size()
                    date_fig = px.bar(by_day, x="fecha", y="size", color="severity",
                                      color_discrete_map=SEVERITY_COLORS, title="Incidencias por fecha",
                                      labels={"size": "Incidencias", "fecha": "Fecha"})
                    st.plotly_chart(_style_figure(date_fig), width="stretch")


_render_dashboard()
st.sidebar.divider()
st.sidebar.caption("Umbrales de demostración configurables. No representan límites industriales certificados.")
