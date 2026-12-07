# Sistema Inteligente de Monitoreo Minero

Prototipo de demostración que conecta un simulador de sensores con MQTT, persistencia SQLite, detección determinista en Python, análisis opcional con Ollama, distribución de alertas mediante n8n y consulta operativa con Streamlit.

## Estado de la auditoría

- Se conservó la base existente `data/mineria.db` y sus 28 mediciones históricas; la migración crea tablas auxiliares e índices con `CREATE ... IF NOT EXISTS`.
- La detección anterior ya era determinista, pero la severidad solo tenía dos niveles y no validaba datos no finitos.
- El receptor guardaba lecturas, pero no creaba ni mantenía incidencias persistentes. La supresión de duplicados era solo memoria temporal y se perdía al reiniciar.
- El dashboard volvía a clasificar lecturas independientemente y no consultaba el ciclo de vida persistido de incidencias.
- `simulator/mqtt_receiver.py` era un segundo suscriptor. Ahora es una herramienta opcional de observación y no guarda ni notifica.
- No se encontraron `requirements.txt`, `README.md`, workflow exportado de n8n ni configuración Docker Compose al iniciar la auditoría. Las credenciales y servicios externos no se probaron ni modificaron.

## Arquitectura y comportamiento

1. `simulator/sensor_simulator.py` publica JSON para cinco activos simulados por ciclo, con topics `mineria/equipos/<equipment_id>/sensores`. Un solo equipo se puede conservar mediante `EQUIPMENT_ID`.
2. `app/mqtt_client.py` es el receptor principal. Valida el JSON, persiste la lectura y calcula anomalías en Python.
3. `app/database.py` conserva lecturas, incidencias, acciones y estado de las solicitudes al webhook.
4. Python determina severidad y crea una incidencia por equipo y variable afectada. Mediciones adicionales actualizan la incidencia activa en lugar de duplicarla.
5. Para resolverla se exigen tres lecturas consecutivas dentro de la banda de recuperación (configurable con `RECOVERY_READINGS`). Los márgenes internos predeterminados son 2 °C, 0.5 mm/s y 0.2 bar. Una lectura que sale de la banda reinicia el contador. La vista de incidencias muestra el contador consecutivo actual; la base no conserva un registro separado por cada paso de recuperación.
6. Solo al crear una incidencia se registra una alerta pendiente en la misma transacción SQLite. El envío HTTP se ejecuta en un hilo aparte y las pendientes se recuperan al reiniciar. Los errores temporales (conexión, timeout, HTTP 408/429 y 5xx) tienen hasta `N8N_MAX_ATTEMPTS` intentos con pausa `N8N_RETRY_DELAY_SECONDS`. Cada intento queda en `notification_attempts`. La base diferencia `pendiente`, `en_proceso`, `error_webhook` y `aceptada_por_n8n`; HTTP 2xx confirma recepción del webhook, no entrega a Telegram.
7. Ollama explica anomalías ya confirmadas; la indisponibilidad del modelo no bloquea la detección ni el procesamiento MQTT.
8. `app/main.py` ofrece cinco vistas: Dashboard general, Monitoreo IoT, Gestión de incidencias, Inteligencia artificial e Historial y estadísticas. El refresco de 10 segundos vuelve a cargar toda la vista.

### Parámetros de demostración

Por defecto: temperatura máxima 85 °C, vibración máxima 10 mm/s, presión entre 4 y 8 bar. **No son límites industriales certificados.** La severidad usa desviación relativa desde el umbral correspondiente: menor a 3% = Baja, 3% a menos de 10% = Media, 10% a menos de 20% = Alta y 20% o más = Crítica. Todos los cortes pueden configurarse mediante variables `SEVERITY_*_RATIO`.

Al iniciar, el sistema valida el orden de los cortes, los límites de presión y que los márgenes de recuperación dejen una banda alcanzable. `RECOVERY_READINGS` y `N8N_MAX_ATTEMPTS` deben ser enteros positivos; `N8N_RETRY_DELAY_SECONDS` debe ser un valor finito no negativo. Una configuración inválida detiene el arranque con un error explícito.

## Instalación en Windows PowerShell

Requiere Python 3.11 o posterior y servicios locales de EMQX, Ollama y n8n cuando se quieran validar esas integraciones.

```powershell
cd C:\ruta\a\Sistema-Monitoreo-Minas
py -3 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

`.env.example` contiene únicamente valores demostrativos. PowerShell no carga automáticamente `.env`; establece solo las variables que quieras cambiar antes de iniciar cada proceso, por ejemplo:

```powershell
$env:MQTT_BROKER = "localhost"
$env:MQTT_PORT = "1883"
$env:N8N_WEBHOOK_URL = "http://localhost:5678/webhook/alertas-mineras"
$env:OLLAMA_MODEL = "qwen2.5:3b"
# El simulador publica cinco equipos por defecto; define EQUIPMENT_ID para volver a un solo activo.
$env:SIMULATOR_ANOMALY_EVERY = "20"
```

Si EMQX requiere autenticación, establece `MQTT_USERNAME` y `MQTT_PASSWORD` en el entorno, no en el código. `MINING_DB_PATH` acepta una ruta absoluta o relativa al directorio desde el que se inicia el proceso.

## Ejecución

Abre terminales separadas desde la raíz del repositorio:

```powershell
# Terminal 1: receptor principal; crea/migra el esquema conservando el histórico.
python -m app.mqtt_client

# Terminal 2: simulador de sensores.
python -m simulator.sensor_simulator

# Terminal 3: dashboard.
streamlit run app/main.py
```

El dashboard abre normalmente en `http://localhost:8501`. La base descubre los equipos desde las lecturas almacenadas; no hay nombres ni tipos de activo en el esquema actual, por lo que la interfaz muestra sus identificadores reales sin asignarles etiquetas inventadas. Para observar MQTT sin guardar datos duplicados, inicia opcionalmente `python -m simulator.mqtt_receiver`.

El simulador publica una medición por equipo cada tres segundos. Cada veinte ciclos (aproximadamente un minuto) se publica una anomalía controlada en un solo activo. La desviación recorre niveles medidos que producen severidad Baja, Media, Alta y Crítica mediante los umbrales de Python; cuatro de cada diez eventos programados caen en Alta o Crítica. Define `SIMULATOR_ANOMALY_EVERY=0` para desactivar esas anomalías o un entero menor para demostrarlas con mayor frecuencia. Si se configura `MQTT_PUBLISH_TOPIC` para la flota, debe incluir `{equipment_id}`. Para ejecutar un único equipo y conservar el uso anterior: `$env:EQUIPMENT_ID = "MOTOR-001"`.

## Configurar n8n y Telegram manualmente

No había un workflow exportado disponible para inspección y no se accedió a una instancia conectada. En el workflow actual:

1. Mantén el Webhook `POST /webhook/alertas-mineras` y conserva el objeto JSON recibido. Se mantienen los campos originales (`equipo`, `variable`, `valor`, `unidad`, `umbral`, `condicion`, `severidad`, `estado`, `timestamp`); `event_id` es un campo adicional estable para los reintentos.
2. Elimina del nodo Code cualquier cálculo porcentual o modificación de `severidad`. La severidad ya llega de Python.
3. Configura Switch sobre `{{$json.severidad}}` con cuatro salidas exactas: `Baja`, `Media`, `Alta`, `Crítica`; conecta cada salida a su nodo Telegram correspondiente. `estado` conserva el valor anterior `Anomalia` para compatibilidad.
4. Usa en el mensaje `equipo`, `variable`, `valor`, `unidad`, `umbral`, `condicion`, `severidad`, `estado` y `timestamp` del JSON de entrada. No reclasifiques ni sustituyas valores.
5. Configura la respuesta del webhook al terminar la recepción del workflow. Una respuesta 2xx indica aceptación por n8n; revisa la ejecución del nodo Telegram para confirmar la entrega real. La tabla local registra solo aceptación/error del webhook y nunca afirma entrega Telegram.
6. Añade antes de Telegram una comprobación idempotente de `event_id`, y registra el identificador como procesado solo cuando la ejecución de Telegram tenga éxito. Así n8n puede reconocer el mismo evento si el receptor reintenta tras un timeout. No edites credenciales para aplicar esta lógica. Los errores HTTP permanentes (otros 4xx) no se reintentan; los temporales agotan el número configurado y quedan en `error_webhook` con el detalle de cada intento. Las solicitudes aceptadas por n8n nunca se reenvían automáticamente.

El flujo existente debe probarse manualmente con cuatro payloads sintéticos (uno por severidad) y credenciales de Telegram ya configuradas. No se hicieron envíos durante la auditoría.

## Base de datos

La ruta predeterminada es `data/mineria.db`. Se mantienen las tablas existentes `sensor_readings`, `incidents`, `notifications` e `incident_actions`; `incident_recovery` guarda el contador consecutivo de recuperación y `notification_attempts` conserva los resultados de cada envío HTTP. Las claves foráneas están habilitadas en cada conexión y las escrituras de una lectura, sus incidencias y solicitudes pendientes se realizan en una transacción. No se eliminan incidencias resueltas ni intentos anteriores.

Antes de la implementación se creó una copia de seguridad en `backups/20261206-221759/`, incluida una copia consistente de SQLite. Mantén copias periódicas de `data/mineria.db` si el sistema se usa más allá de una demostración.

## Pruebas locales y límites

Ejecuta las pruebas unitarias sin EMQX, Ollama, n8n ni Telegram:

```powershell
python -m unittest -v test_system
python -m compileall -q app simulator test_system.py
```

Las pruebas usan una base temporal y simulan las llamadas externas; ninguna envía mensajes a Telegram. Comprueban reintentos HTTP, registro y recuperación de intentos, estados aceptados, payload, cinco equipos/topics del simulador y renderizado de las cinco vistas con refresco activado. No verifican conexión real con el broker, recepción en n8n/Telegram ni disponibilidad de Ollama. Para validar MQTT, arranca EMQX, el receptor y el simulador, y comprueba nuevas filas en `sensor_readings` e incidencias en el dashboard. Para Ollama, confirma `ollama list` y ejecuta el análisis desde el dashboard. Para Telegram, revisa el resultado del nodo y la ejecución de n8n; el estado `aceptada_por_n8n` por sí solo no demuestra entrega.

## Notas operativas

- Mantén EMQX en el puerto MQTT `1883`; dashboard EMQX suele exponerse en `18083`. El webhook local por defecto usa n8n en `5678`; Ollama usa `11434`.
- El proyecto no incluía configuración Docker. No se añadieron contenedores ni volúmenes para evitar interferir con instalaciones locales existentes. Usa tus contenedores actuales de EMQX/n8n y conserva sus volúmenes.
- Para cambiar valores, define las variables de entorno descritas en `.env.example`. No guardes tokens de Telegram, claves de n8n ni contraseñas en el repositorio.
- `test_ai.py` es un ejemplo manual que llama a Ollama. No lo uses como prueba local offline; `test_system.py` es el conjunto de regresión sin servicios externos.


## Dashboard severity test

The dashboard section `Pruebas de severidad` sends a transient webhook payload for Media, Alta, or Crítica. It reuses the configured `N8N_WEBHOOK_URL` and the production payload fields, and adds `es_prueba: true` plus `etiqueta: ALERTA DE PRUEBA`. It does not write readings, incidents, or notification outbox rows. Baja is suppressed before the webhook, matching production notification policy.

The existing n8n workflow must retain its Switch on `{{$json.severidad}}` with exact outputs `Media`, `Alta`, and `Crítica`. To make the test tag visible in Telegram, prepend `{{$json.etiqueta}}` (or a conditional expression checking `$json.es_prueba`) to the Telegram node's existing message text. Keep the rest of the message unchanged. This project does not edit or verify the workflow configuration; an HTTP 2xx only confirms webhook acceptance, so inspect the n8n execution and Telegram delivery separately.
