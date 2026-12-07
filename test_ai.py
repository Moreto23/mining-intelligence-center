
from app.artificial_intelligence import analyze_incident

# Datos simulados de un equipo minero
result = analyze_incident(
    equipment_id="MOTOR-001",
    temperature=94.5,
    vibration=11.2,
    pressure=6.5
)

# Mostrar resultado del analisis
print("\n========== ANALISIS DE IA ==========\n")
print(result)
print("\n====================================")
