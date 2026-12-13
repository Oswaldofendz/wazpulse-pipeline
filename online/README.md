# WaCapital online

**02/12/2026:** [doble imagen opcional para X](docs/growth-research-2026-11-18.md). Al preparar cada texto puedes elegir la portada habitual o dos imágenes complementarias: protagonista y contexto. La revisión de Telegram y el enlace móvil admiten ambos archivos, con créditos de los retratos y distinción entre datos de mercado e ilustraciones.

**01/12/2026:** [corrección de solicitudes nuevas de vídeo](docs/bot-availability.md). El vídeo narrado utiliza la fuente original sin depender de que el carrusel cumpla su maquetación. Se corrigieron el margen de almacenamiento y el rechazo de aperturas breves; los rechazos dejan explicación visible y diagnóstico privado.

**01/12/2026:** [investigación y mejoras editoriales](docs/growth-research-2026-11-18.md) y [lista de tareas verificable](docs/optimization-plan.json). Selección de noticias con actualidad y variedad, tuits con hechos concretos, guiones de ritmo variable y medición de retención en `/auditoria`. El orden editorial es una hipótesis propia; no representa una probabilidad de viralidad ni datos de tendencias. Se conservan el coste gratuito y la aprobación humana.

**30/11/2026:** [cascada por recursos independientes y recuperación de vídeos terminados](docs/production-cascade.md). Los diagnósticos distinguen integración preparada, cuenta conectada y generación comprobada. ModelScope sigue pendiente de conexión; las API de pago permanecen desactivadas.

**30/11/2026:** [respuesta visible al botón de vídeo y titulares recientes con límites](docs/bot-availability.md). El diagnóstico privado permite separar problemas de Telegram, cola y filtros editoriales.

**29/11/2026:** [reutilización de narración, avisos por etapa y contexto de escenas](docs/production-optimization.md); [recuperación automática y causa de imágenes atascadas](docs/image-recovery.md); [cupos coordinados, recuperación y voz CPU](docs/media-reliability.md); [montaje de creador y voz expresiva](docs/creator-reels.md); [respaldos reales de IA](docs/image-fallbacks.md) y [vídeos con movimiento generado](docs/news-videos.md). Cada lámina recibe una imagen propia. El botón «Crear vídeo de esta noticia» genera planos con Wan 2.2, movimiento de personas y objetos, guion breve, narración continua en español, subtítulos sincronizados y logo; entrega un MP4 vertical para revisión humana. El montaje narrado de fotografías está retirado del formato predeterminado. Las descripciones posteriores conservan el historial del proyecto.

**Última hora, 05/11/2026:** [vigilancia directa, fuentes rápidas y gráficos sin IA](../docs/ULTIMA-HORA-2026-11-05.md).
Precios cada minuto y seis RSS directos cada dos minutos, independientes de la
recopilación de WaStake. Desde el 6 de noviembre, los avisos RSS llegan en
español con sus botones de revisión desde el primer mensaje.
Se conservan los límites gratuitos y la aprobación humana. La migración aditiva
`fast-schema.sql` precede a activar las opciones privadas `FAST_ENABLED` y
`FAST_ALERTS_ENABLED`. `/rapido` muestra la salud de esta vía.

**Compartir desde el móvil:** [texto y portada juntos mediante el menú del sistema](../docs/COMPARTIR-X-2026-11-05.md).
El nuevo botón aparece al aprobar X y mantiene las opciones manuales. Necesita
verificación en el teléfono real; no publica ni utiliza la API de pago de X.

**Actualización 05/11/2026:** [revisión móvil por red y respaldo de imágenes](../docs/TELEGRAM-MOVIL-2026-11-05.md).
La notificación inicial es breve. Elegir Twitter/X, TikTok o Instagram muestra
solo su borrador; un segundo botón prepara una portada X o cinco láminas de la
red elegida. Los carruseles se entregan agrupados, sin volver a enviar archivos
al aprobar la versión final. Aplicar `platform-schema.sql` antes de desplegar.
El resto de este documento incluye descripciones históricas del flujo anterior.

Recoge noticias del agregador público de WaStake, prepara materiales editoriales
con su IA actual y los envía a revisión del propietario por Telegram.
Después de aprobar, entrega un archivo de texto con X, Instagram, carrusel,
guion TikTok/Shorts y dirección visual. La publicación en redes es manual.

La ampliación visual genera una ilustración con Workers AI, una portada PNG
para X y cinco láminas de carrusel, entregadas en Telegram para una segunda
aprobación. Consulta [el funcionamiento, límites y recuperación](../docs/IMAGENES-2026-10-31.md).
La plantilla mantiene MEDIA_ENABLED=false; la configuración privada de la
cuenta real determina si está activada.

La actualización del 02/11 incorpora [variedad de escenas, paletas y composiciones](../docs/VARIEDAD-VISUAL-2026-11-02.md)
y [limpieza automática con protección de espacio](../docs/ALMACENAMIENTO-2026-11-02.md).
Los originales ya entregados mantienen su diseño y aprobación.
El [flujo actualizado para X](../docs/PUBLICACION-X-2026-11-02.md) conserva frases
completas y entrega la portada del mismo trabajo junto al borrador sin enlace.
La [segunda fase para otras redes](../docs/REDES-2026-11-02.md) prepara cinco
láminas adaptadas a Instagram y TikTok, captions y guion corto. El comando
/redes ID entrega el documento de borrador de una noticia aprobada, sin llamar
otra vez a IA. Todavía no produce voz ni MP4 ni publica en esas redes.

Estado al 31 de octubre de 2026: desplegado en Cloudflare Free, D1 conectado,
recolección y análisis activados; Telegram conectado. Se confirmó una primera
noticia analizada y enviada al propietario, su aprobación y la entrega del
archivo. La prueba completa se documenta en
[el registro del despliegue](../docs/DESPLIEGUE-2026-10-31.md).

## Alojamiento y costes

Destino: Cloudflare Workers **Free** + D1 **Free**. El archivo histórico de
Supabase se conserva sin modificarlo ni trasladar sus credenciales.
La nueva cola D1 está asociada únicamente al Worker y no tiene una API pública
para leer sus noticias, textos o identificadores personales.

Se usa el backend actual de WaStake en Render para noticias y redacción.
No se añade una suscripción ni un proveedor de IA de pago. El código no
puede consultar ni garantizar la modalidad de facturación de las cuentas
externas: activar IA requiere conservar Groq/Gemini en las cuotas gratuitas.
Una clave disponible no prueba por sí sola que una cuenta sea gratuita.

Límites iniciales:

- Recolección cada diez minutos, en minutos 3, 13, 23, 33, 43 y 53 UTC.
- La ampliación visual avanza un paso por minuto fuera de esos minutos.
- Hasta ocho noticias incorporadas por ciclo; antigüedad máxima de 24 h.
- Análisis solo de noticias de las últimas seis horas.
- Relevancia inicial mínima 65/100, y editorial mínima 4/5.
- Una llamada editorial por ciclo y seis al día UTC por defecto.
- Límite configurable de llamadas entre 0 y 16; también cuenta los fallos.
- Como máximo un envío automático de revisión por ciclo.
- La cola se detiene para incorporar noticias al llegar a 5.000 registros.
- La aprobación formatea el texto revisado y, si MEDIA_ENABLED=true,
  encola la ilustración: presupuesto separado de tres intentos/día UTC.

El límite mide llamadas a /api/analysis/news-angle, no las llamadas internas
que ese backend pueda hacer a Groq/Gemini durante un reintento o fallback.
No sustituye los límites del proveedor.

Cloudflare Free tiene 10 ms de CPU por invocación y 100.000 solicitudes/día;
D1 tiene sus propios límites de lectura/escritura y espacio. La espera de red
no cuenta como CPU, pero sí el procesamiento de JSON y el código local.
El paquete es pequeño; el cumplimiento real de CPU se medirá en Cloudflare.
Si se supera una cuota o falla una fuente, la aplicación debe quedar pendiente,
sin cambiar de plan. El flujo editorial se verificó en producción; la ampliación
visual tiene su propio registro de pruebas y entrega.

La consulta periódica recoge noticias reales; no es un ping artificial para
evitar que Render duerma. Si Render está apagado o arrancando, el ciclo puede
fallar y se vuelve a intentar en el siguiente horario. No hay garantía de
entrega instantánea ni cobertura de todos los acontecimientos.

## Controles implementados

- PIPELINE_ENABLED y AI_ENABLED están en false de forma inicial.
- Fuente fija de noticias: /api/market/impact-alerts del backend de WaStake.
- Se aceptan únicamente enlaces HTTPS de las nueve fuentes actuales
  (Fed, BCE, CNBC, CoinDesk, CoinTelegraph y BBC); no se sigue ningún
  enlace del artículo ni se realiza scraping desde este Worker.
- Fechas futuras, antiguas, fuentes marcadas como obsoletas y opiniones
  identificadas por el agregador quedan excluidas.
- No se aceptan puntuaciones de IA ausentes, fraccionarias o fuera de 1–5.
- Deduplicación por enlace canónico y clave de evento, además de un bloqueo
  de ciclo y un presupuesto diario persistente.
- Telegram requiere secreto del webhook, chat y propietario coincidentes.
  Los grupos requieren TELEGRAM_APPROVER_ID explícito.
- Una aprobación debe corresponder al mensaje original y estado pendiente.
- La bandeja persistente permite recuperar aprobaciones tras reinicios.
- Los envíos con resultado incierto se retienen para intervención del usuario;
  no se reenvían a ciegas.
- No hay llamadas a publicadores de redes, generación de imágenes de pago,
  borrado automático de archivos o cambios al esquema antiguo de Supabase.

Los textos se basan en titular y extracto RSS. La valoración de relevancia
es una heurística editorial, no una auditoría factual, una probabilidad de
mercado o una señal de inversión. El revisor debe abrir la fuente original.

## Preparación local

Requiere Node 22.13 o posterior. Ejecutar dentro de online:

    npm ci
    npm test
    npx wrangler deploy --dry-run --outdir .wrangler/build

Las pruebas usan SQLite real local y red sustituida. No contactan al bot.
La construcción con --dry-run no publica ni crea recursos en Cloudflare.

## Activación en la cuenta del propietario

1. Iniciar sesión en una cuenta de Cloudflare que conserve el plan Free.
   Si la cuenta debe crearse, el propietario completa sus términos y acceso.

2. Desde online:

       npx wrangler login
       npx wrangler d1 create wacapital-editorial

   Copiar el identificador REAL devuelto por el segundo comando, y ejecutar:

       node scripts/prepare-config.mjs ID_REAL_DE_D1
       npx wrangler d1 execute wacapital-editorial --remote --file schema.sql --config wrangler.local.jsonc

   Estos comandos crean únicamente una cola nueva. No usan Supabase.
   No ejecutar SQL de la reconstrucción histórica sobre la base antigua.

3. Introducir los secretos en Cloudflare, uno por uno. Los comandos solicitan
   el valor en privado; no pegarlos en el chat ni guardarlos en Git:

       npx wrangler secret put TELEGRAM_BOT_TOKEN --config wrangler.local.jsonc
       npx wrangler secret put TELEGRAM_CHAT_ID --config wrangler.local.jsonc
       npx wrangler secret put TELEGRAM_APPROVER_ID --config wrangler.local.jsonc
       npx wrangler secret put TELEGRAM_WEBHOOK_SECRET --config wrangler.local.jsonc
       npx wrangler secret put ADMIN_TOKEN --config wrangler.local.jsonc

   El token y el usuario/chat de Telegram deben ser los reales del propietario.
   TELEGRAM_WEBHOOK_SECRET debe ser un secreto nuevo aleatorio, entre 16 y
   256 caracteres alfanuméricos, guion o guion bajo. ADMIN_TOKEN es otro
   secreto independiente. No reutilizar claves de Supabase ni proveedores IA.

4. Desplegar inicialmente en pausa:

       npx wrangler deploy --config wrangler.local.jsonc

   Abrir la URL REAL que devuelva Cloudflare, seguida de /health.
   Debe mostrar service=wacapital-online, enabled=false y databaseBound=true.
   El identificador de cuenta, base y URL se incorporan solo cuando existan.

5. Activar PIPELINE_ENABLED=true en la configuración local y volver a desplegar.
   Mantener AI_ENABLED=false para comprobar la recolección sin gastar cuota IA.
   Consultar /admin/status con Authorization: Bearer ADMIN_TOKEN mediante
   una herramienta privada; no incluir ese token en una URL.

6. Conectar el bot. El proceso viejo de polling debe permanecer detenido.
   El propietario configura temporalmente TELEGRAM_BOT_TOKEN y
   TELEGRAM_WEBHOOK_SECRET en su terminal privada, con los mismos valores
   que guardó en Cloudflare. Ejecutar:

       node scripts/connect-telegram.mjs https://URL_REAL_DEL_WORKER.workers.dev

   El script valida el Worker y registra el webhook sin borrar los mensajes
   pendientes. Este paso se verificó en la instalación del 31/10/2026.

7. Enviar /estado al bot desde el usuario autorizado. Comprobar la respuesta.
   Después activar AI_ENABLED=true, confirmar las cuotas gratuitas de las
   cuentas de IA que ya usa WaStake y probar UNA noticia nueva.

8. Aprobar esa noticia en Telegram y comprobar el archivo recibido.
   Verificar que un usuario ajeno y un botón repetido no generan otra entrega.
   Medir CPU/errores en Cloudflare antes de dejar activo el horario.

## Comandos del bot

La carga de carruseles aprobados como borradores de TikTok, su activación
pendiente y los límites están documentados en [TIKTOK.md](TIKTOK.md).

- /estado: estado del flujo y llamadas editoriales del día.
- /pendientes: hasta cinco noticias pendientes recientes.
- /paquetes: últimos cinco paquetes aprobados y estado de su entrega.
- /revisar ID: reenvío solicitado por el propietario; invalida botones del
  mensaje anterior cuando se guarda el nuevo.
- /paquete ID: vuelve a enviar un paquete aprobado, bajo solicitud explícita.

Los ID aparecen en /pendientes y en el nombre del paquete. Los archivos
contienen borradores y guiones, no vídeos renderizados ni imágenes.

## Verificación realizada

- Las pruebas de esta versión usan SQLite real y red controlada; el recuento
  y las comprobaciones finales están en el registro del despliegue.
- Construcción y despliegue con Wrangler 4.156.0 confirmados.
- Instalación: auditoría npm con cero vulnerabilidades informadas.
- Prueba de lectura pública: HTTP 200, nueve fuentes, veinte noticias
  recibidas, diecisiete aceptadas por los filtros en el momento de consulta.
- La autorización de Cloudflare se completó con el propietario, y después
  se verificó el plan Free ($0) en su panel.
- El propietario autorizó explícitamente trasladar solo el token y destino
  de Telegram desde Railway a los secretos cifrados de Cloudflare. No se
  imprimieron sus valores ni se copiaron otras credenciales.
- Se corrigió una diferencia real del entorno Workers: no admite
  redirect:error. Se usa redirect:manual y se rechazan respuestas 3xx.
- Se generan dos secretos internos aleatorios. Su copia local se guarda
  cifrada con DPAPI de Windows, fuera de Git. Los ayudantes administrativos
  requieren PowerShell 7 (pwsh) y nunca imprimen esos secretos.

## Operación desde el PC autorizado

Los secretos internos ya configurados permiten usar:

    node scripts/admin.mjs status
    node scripts/admin.mjs telegram-info

El comando tick ejecuta un ciclo real: con IA activa puede consumir una llamada
del presupuesto diario y enviar una noticia a Telegram. No usarlo como sondeo.

El registro del webhook puede gestionarse en el propio Worker con
telegram-connect. Requiere administración autenticada, propietario configurado
y WORKER_ORIGIN igual al dominio que recibe la petición. No revela el token
del bot y conserva las actualizaciones pendientes.

Los botones antiguos de Railway no corresponden a la nueva cola D1. El
historial de Supabase se conserva, y las nuevas aprobaciones se hacen en los
mensajes que entregue este servicio.

## Siguiente iteración

Comprobar fuentes por activo, reglas de agrupación de eventos repetidos y
derechos de materiales. Añadir producción de carruseles/vídeo después de
validar esta primera entrega, sin convertir imágenes IA en una dependencia
de pago. Reutilizar el prototipo WaNews requiere su propia auditoría.

## Referencias

- https://developers.cloudflare.com/workers/platform/limits/
- https://developers.cloudflare.com/workers/platform/pricing/
- https://developers.cloudflare.com/d1/platform/limits/
- https://developers.cloudflare.com/workers/configuration/cron-triggers/
- https://developers.cloudflare.com/d1/worker-api/prepared-statements/
- https://core.telegram.org/bots/api#setwebhook

## Comparación privada de vídeos (opcional)

Las variantes nuevas se controlan en una única variable de texto VIDEO_EXPERIMENTS, cuyo valor es un objeto JSON. Así no se consume una variable de Cloudflare por cada opción. Por defecto es {}: la configuración aprobada continúa activa. Claves booleanas permitidas:

| Clave | Función |
|---|---|
| VIDEO_SCRIPT_V13_ENABLED | Guion compacto, contexto de 2200 caracteres y dirección editorial |
| GROQ_STRUCTURED_OUTPUT_ENABLED | Esquema estricto en las llamadas que lo solicitan; fallback tras un 400 confirmado |
| VIDEO_VOICE_BALANCED_ENABLED | Identidad experimental de Jorge +8%, es-MX; el perfil +20% se conserva |
| VIDEO_RELEVANT_FOOTAGE_ENABLED | Puntuación por frase, tarjetas cuando no encaja y máximo dos escenas generadas |
| VIDEO_STATIC_FOOTAGE_ENABLED | Catálogo preparado y verificado, sin navegador para obtener los clips |
| VIDEO_CLEAN_EDIT_ENABLED | Menos texto simultáneo y portada con metraje cuando falta un sujeto identificado |
| VIDEO_AUDIO_POLISH_ENABLED | Filtro y compresión suaves; conserva duración y subtítulos |
| VIDEO_ORIGINAL_BED_ENABLED | Cama tonal original con ducking; desactivada en la comparación inicial |
| VIDEO_SHORT_SHOTS_ENABLED | Tope opcional de tres segundos de metraje por plano, sin repetirlo |
| VIDEO_QUALITY_METRICS_ENABLED | Informe de relevancia heurística, pausas, palabras, audio y reservas observadas |
| VIDEO_LAB_ENABLED | Laboratorio privado autenticado, excluido del envío automático a Telegram |
| VIDEO_SCRIPT_GUARDS_ENABLED | Evidencia solo del original, apertura máxima de 18 palabras y comprobación conservadora de porcentajes y periodos; normaliza miles con espacios solo si el valor está documentado |

Ejemplo de VIDEO_EXPERIMENTS: {"VIDEO_LAB_ENABLED":true}. La noticia fija es ficticia y se identifica visualmente en todas las imágenes de la comparación. El script local solo coordina solicitudes y descarga los resultados: guion, voz y montaje se ejecutan en servicios de nube.

Con las credenciales protegidas ya configuradas, ejecutar desde online:

~~~text
node scripts/video-comparison.mjs run --variant=before
node scripts/video-comparison.mjs run --variant=after
node scripts/video-comparison.mjs run --variant=after --temperature=0.5
~~~

El resultado se guarda en work/video-comparison-2026-12-12. Una espera de cuota se respeta: volver a ejecutar retoma la misma edición y no reinicia contadores. También se permiten create, step, status y download. Antes/después usan cachés e identidades separadas. Los datos de prueba no entran en la cola normal ni se publican en redes.

Los metadatos role/tone/pauseAfter son dirección editorial. La variante de voz inicial sigue siendo una sola locución continua; no se han añadido etiquetas SSML no soportadas ni cortes de palabras. La variante permite medir la mejora sin asumir que una locución por bloque suene mejor. Las métricas PCM no se presentan como LUFS. Chatterbox permanece fuera del flujo activo.

Diagnóstico privado: voice-check hace una comprobación breve cacheada por día y respeta el circuito del proveedor. preview-jorge permite una única prueba completa sobre una muestra aún sin renderizar que usó un respaldo; conserva el audio anterior si falla. repair-render solo recupera una vez el fallo confirmado de escenas nulas; refresh-edit recompone una vez una muestra nueva, reutilizando audio y metraje. Ninguna de estas acciones reinicia cuotas ni permite editar vídeos aprobados.

Resultados, límites y tareas siguientes: [Evaluación de recomendaciones](docs/video-recommendations-2026-12-12.md).

El catálogo preparado está en public/footage: 20 fragmentos con manifiesto, huella de preparación, SHA-256, autor y licencia. Son archivos estáticos del proyecto, fuera del paquete JavaScript. `npm run check:footage` comprueba su integridad; `npm run build:footage` reconstruye solo entradas nuevas o modificadas con Chrome y fuentes públicas. No descarga modelos de IA. La producción lee los archivos desplegados y funciona con el PC apagado. Ante un archivo ausente, antiguo o corrupto se conserva la ruta anterior.

`npm run test:encoder` hace una codificación real con una señal de prueba, un clip y dos tarjetas. El flujo de GitHub ejecuta la suite, la comprobación de archivos y esa prueba para cambios del proyecto, sin claves de cuentas ni noticias privadas. No se usa GitHub Actions como servidor de vídeos del bot.

Las esperas del navegador distinguen frecuencia, concurrencia y uso diario. Se consulta el consumo real: 600 segundos es el máximo del plan gratuito. Una respuesta 429 genérica por sí sola no acredita una cuota diaria agotada. Los informes separan tiempo de metraje y gráficos, tramo continuo más largo de gráficos, voz solicitada y real, y tiempos de montaje medidos; estos tiempos no equivalen a uso facturado.

La variante privada `quality` añade una noticia ficticia de resultados empresariales, separada de las muestras solares. Usa el guion v13 y los controles nuevos, con la voz Jorge aprobada y sin el tratamiento experimental de audio: `node scripts/video-comparison.mjs run --variant=quality`. No se envía al bot ni se publica automáticamente. El diagnóstico de cupos identifica el montaje final por separado de las neuronas y de ZeroGPU; varios modelos de una cuenta no representan varios respaldos de montaje.

`quality-footage` compara una nueva selección de planos con la muestra `quality` ya terminada, copiando dentro de D1 exactamente su guion, voz y subtítulos: `node scripts/video-comparison.mjs run --variant=quality-footage`. Las previsiones de ingresos admiten planos de documentos, mientras que los servidores mencionados expresamente tienen prioridad sobre la cantidad de dinero invertida. «Previsión del tiempo» y «servidores públicos» no activan esos planos.

La producción 0.47.9 tiene activados v13, el esquema estricto de Groq y los controles de guion para solicitudes nuevas. La voz equilibrada, el audio experimental y los recortes de tres segundos siguen desactivados. La configuración de referencia conserva los flags apagados como respaldo; el despliegue de producción los concentra en `VIDEO_EXPERIMENTS`. [Plan, pruebas y límites pendientes](docs/video-action-plan-2026-12-13.md).
