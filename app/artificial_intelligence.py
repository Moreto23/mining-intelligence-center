
"""Deterministic anomaly rules and optional Ollama incident explanations."""

from __future__ import annotations

import math
import os
from typing import Any

import requests

OLLAMA_URL = os.getenv("OLLAMA_URL", "http://localhost:11434/api/generate")
MODEL = os.getenv("OLLAMA_MODEL", "qwen2.5:3b")
OLLAMA_TIMEOUT = max(1, float(os.getenv("OLLAMA_TIMEOUT", "30")))

# Demonstration parameters. They are configurable and are not certified limits.
THRESHOLDS = {
    "temperature_max": float(os.getenv("TEMPERATURE_MAX", "85")),
    "vibration_max": float(os.getenv("VIBRATION_MAX", "10")),
    "pressure_min": float(os.getenv("PRESSURE_MIN", "4")),
    "pressure_max": float(os.getenv("PRESSURE_MAX", "8")),
}

# Severity classification based on deviation from the configured threshold.
SEVERITY_MEDIUM_RATIO = float(os.getenv("SEVERITY_MEDIUM_RATIO", "0.03"))
SEVERITY_HIGH_RATIO = float(os.getenv("SEVERITY_HIGH_RATIO", "0.10"))
SEVERITY_CRITICAL_RATIO = float(os.getenv("SEVERITY_CRITICAL_RATIO", "0.20"))

# A reading must remain inside these inner bands for RECOVERY_READINGS samples.
RECOVERY_BANDS = {
    "Temperatura": (
        "max",
        THRESHOLDS["temperature_max"] - float(os.getenv("TEMP_RECOVERY_MARGIN", "2")),
    ),
    "Vibración": (
        "max",
        THRESHOLDS["vibration_max"] - float(os.getenv("VIBRATION_RECOVERY_MARGIN", "0.5")),
    ),
    "Presión": (
        "range",
        THRESHOLDS["pressure_min"] + float(os.getenv("PRESSURE_RECOVERY_MARGIN", "0.2")),
        THRESHOLDS["pressure_max"] - float(os.getenv("PRESSURE_RECOVERY_MARGIN", "0.2")),
    ),
}


def validate_parameters(
    thresholds: dict[str, float] | None = None,
    margins: dict[str, float] | None = None,
    severity_ratios: tuple[float, float, float] | None = None,
) -> None:
    """Reject settings that make severity ordering or recovery impossible."""
    threshold_values = thresholds or THRESHOLDS

    margin_values = margins or {
        "temperature": float(os.getenv("TEMP_RECOVERY_MARGIN", "2")),
        "vibration": float(os.getenv("VIBRATION_RECOVERY_MARGIN", "0.5")),
        "pressure": float(os.getenv("PRESSURE_RECOVERY_MARGIN", "0.2")),
    }

    ratios = severity_ratios or (
        SEVERITY_MEDIUM_RATIO,
        SEVERITY_HIGH_RATIO,
        SEVERITY_CRITICAL_RATIO,
    )

    values = [*threshold_values.values(), *margin_values.values(), *ratios]

    if not all(math.isfinite(float(value)) for value in values):
        raise ValueError(
            "Los umbrales, márgenes y cortes de severidad deben ser finitos."
        )

    if threshold_values["temperature_max"] <= -273.15:
        raise ValueError("TEMPERATURE_MAX debe estar por encima del cero absoluto.")

    if threshold_values["vibration_max"] <= 0:
        raise ValueError("VIBRATION_MAX debe ser mayor que cero.")

    if (
        threshold_values["pressure_min"] < 0
        or threshold_values["pressure_max"] <= threshold_values["pressure_min"]
    ):
        raise ValueError(
            "Los límites de presión deben cumplir 0 <= mínimo < máximo."
        )

    if (
        margin_values["temperature"] < 0
        or threshold_values["temperature_max"] - margin_values["temperature"] < -273.15
    ):
        raise ValueError(
            "TEMP_RECOVERY_MARGIN debe permitir una lectura física de recuperación."
        )

    if (
        margin_values["vibration"] < 0
        or threshold_values["vibration_max"] - margin_values["vibration"] < 0
    ):
        raise ValueError(
            "VIBRATION_RECOVERY_MARGIN debe permitir vibración no negativa."
        )

    if (
        margin_values["pressure"] < 0
        or 2 * margin_values["pressure"]
        >= threshold_values["pressure_max"] - threshold_values["pressure_min"]
    ):
        raise ValueError(
            "PRESSURE_RECOVERY_MARGIN debe dejar una banda interna de presión no vacía."
        )

    medium, high, critical = ratios

    if not (0 < medium < high < critical):
        raise ValueError(
            "Los cortes de severidad deben cumplir 0 < medio < alto < crítico."
        )


validate_parameters()


def _number(value: Any, name: str) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError) as error:
        raise ValueError(f"{name} debe ser numérico.") from error

    if not math.isfinite(result):
        raise ValueError(f"{name} debe ser finito.")

    return result


def _severity(deviation: float) -> str:
    if deviation >= SEVERITY_CRITICAL_RATIO:
        return "Crítica"

    if deviation >= SEVERITY_HIGH_RATIO:
        return "Alta"

    if deviation >= SEVERITY_MEDIUM_RATIO:
        return "Media"

    return "Baja"


def detect_anomalies(
    temperature: Any,
    vibration: Any,
    pressure: Any,
) -> list[dict[str, Any]]:
    """Apply only deterministic configured thresholds; never call the AI model."""

    values = {
        "Temperatura": _number(temperature, "temperature"),
        "Vibración": _number(vibration, "vibration"),
        "Presión": _number(pressure, "pressure"),
    }

    specifications = (
        (
            "Temperatura",
            "°C",
            "temperature_max",
            "max",
            "supera el umbral máximo",
        ),
        (
            "Vibración",
            "mm/s",
            "vibration_max",
            "max",
            "supera el umbral máximo",
        ),
    )

    anomalies: list[dict[str, Any]] = []

    for variable, unit, key, direction, condition in specifications:
        value = values[variable]
        threshold = THRESHOLDS[key]

        if value > threshold:
            deviation = (
                (value - threshold) / max(abs(threshold), 1.0)
            )

            anomalies.append({
                "variable": variable,
                "value": value,
                "unit": unit,
                "threshold": threshold,
                "condition": condition,
                "severity": _severity(deviation),
            })

    pressure = values["Presión"]

    for key, comparison, condition in (
        ("pressure_min", "low", "está por debajo del umbral mínimo"),
        ("pressure_max", "high", "supera el umbral máximo"),
    ):
        threshold = THRESHOLDS[key]

        outside = (
            pressure < threshold
            if comparison == "low"
            else pressure > threshold
        )

        if outside:
            deviation = (
                threshold - pressure
                if comparison == "low"
                else pressure - threshold
            ) / max(abs(threshold), 1.0)

            anomalies.append({
                "variable": "Presión",
                "value": pressure,
                "unit": "bar",
                "threshold": threshold,
                "condition": condition,
                "severity": _severity(deviation),
            })

            break

    return anomalies


def is_recovered(variable: str, value: Any) -> bool:
    """Return whether a sample is inside the configured recovery band."""
    reading = _number(value, variable)
    band = RECOVERY_BANDS.get(variable)

    if not band:
        return False

    if band[0] == "max":
        return reading <= band[1]

    return band[1] <= reading <= band[2]


def recovery_state(
    temperature: Any,
    vibration: Any,
    pressure: Any,
) -> dict[str, bool]:
    values = {
        "Temperatura": temperature,
        "Vibración": vibration,
        "Presión": pressure,
    }

    return {
        variable: is_recovered(variable, value)
        for variable, value in values.items()
    }


def build_prompt(
    equipment_id: str,
    anomalies: list[dict[str, Any]],
    reading_data: dict[str, Any] | None = None,
) -> str:

    details = "\n".join(
        f"- {item['variable']}: {item['value']} {item['unit']}; "
        f"{item['condition']}; umbral {item['threshold']} {item['unit']}; "
        f"severidad original de Python: {item['severity']}."
        for item in anomalies
    )

    measured = ""

    if reading_data:
        measured = (
            f"\nLectura histórica real de SQLite "
            f"(ID {reading_data.get('id', 'no disponible')}, "
            f"{reading_data.get('timestamp', 'fecha no disponible')}):\n"
            f"- Temperatura: {reading_data.get('temperature')} °C.\n"
            f"- Vibración: {reading_data.get('vibration')} mm/s.\n"
            f"- Presión: {reading_data.get('pressure')} bar.\n"
        )

    return f"""Eres un asistente de mantenimiento. Python ya confirmó los datos siguientes.
No detectes anomalías nuevas, no recalcules severidad ni alteres cifras. Considera causas como hipótesis.
Limita el análisis a los datos suministrados y no afirmes hechos no observados. Responde en español,
de forma breve y operativa, usando exactamente las secciones Resumen, Causas posibles, Riesgos y Recomendaciones.
Incluye hasta tres recomendaciones.

Equipo: {equipment_id}
{measured}
Anomalías históricas confirmadas por Python (conserva exactamente su severidad):
{details}
"""


def analyze_confirmed_anomalies(
    equipment_id: str,
    anomalies: list[dict[str, Any]],
    reading_data: dict[str, Any] | None = None,
) -> str:
    """Explain historical confirmed anomalies; failures leave detection unaffected."""

    if not anomalies:
        return "No hay anomalías confirmadas para analizar."

    summary = "\n".join(
        f"- {item['variable']}: {item['value']} {item['unit']} "
        f"({item['condition']}; umbral {item['threshold']} {item['unit']}; "
        f"severidad {item['severity']})."
        for item in anomalies
    )

    try:
        response = requests.post(
            OLLAMA_URL,
            json={
                "model": MODEL,
                "prompt": build_prompt(equipment_id, anomalies, reading_data),
                "stream": False,
                "options": {
                    "temperature": 0,
                    "num_predict": 500,
                },
            },
            timeout=OLLAMA_TIMEOUT,
        )

        response.raise_for_status()
        response_data = response.json()
        if not isinstance(response_data, dict):
            raise ValueError("Ollama devolvió una respuesta JSON con formato inesperado.")
        analysis = response_data.get("response", "")
        if not isinstance(analysis, str):
            raise ValueError("Ollama no devolvió texto en el campo 'response'.")
        analysis = analysis.strip()

        if not analysis:
            raise ValueError(
                "Ollama devolvió una respuesta vacía; verifica que el modelo esté disponible."
            )

        return (
            f"Anomalías confirmadas por Python:\n{summary}\n\n"
            f"Análisis de Ollama:\n{analysis}"
        )

    except (requests.RequestException, ValueError, TypeError) as error:
        return (
            f"Anomal\u00edas confirmadas por Python:\n{summary}\n\n"
            f"An\u00e1lisis de IA no disponible ({type(error).__name__}). "
            f"Error concreto: {error}. Comprueba la URL de Ollama ({OLLAMA_URL}), "
            f"el modelo configurado ({MODEL}) y que el servicio responda. "
            f"La incidencia ya fue registrada; el diagn\u00f3stico no modific\u00f3 SQLite."
        )

def analyze_incident(
    equipment_id: str,
    temperature: Any,
    vibration: Any,
    pressure: Any,
) -> str:
    """Backward-compatible helper used by the dashboard and existing scripts."""

    anomalies = detect_anomalies(
        temperature,
        vibration,
        pressure,
    )

    if not anomalies:
        return (
            "ESTADO: NORMAL\n\n"
            "No se detectaron anomalías según los umbrales configurados para demostración."
        )

    return analyze_confirmed_anomalies(equipment_id, anomalies)
