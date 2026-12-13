# Producción y revisión · 11/12/2026

La voz aprobada es Jorge (`edge-jorge-flow-es-mx`): velocidad nativa +20 %, sin aceleración posterior y con `news-flow-v3`. Esta revisión no cambia su timbre, audio ni pausas.

## Pasos y evidencia

1. [x] Revisar la cola y las cuotas reales. A las 15:31 UTC había un trabajo esperando guion por agotamiento de la bolsa compartida de Cloudflare. Cambiar de modelo de Cloudflare no aporta otra cuota. ModelScope continúa sin cuenta verificada; no se cuenta como respaldo activo.
2. [x] Preparar y probar una vía independiente para guiones. Groq `openai/gpt-oss-120b` se usa solo con clave y `GROQ_FREE_VERIFIED=true`. Respeta `Retry-After`, guarda circuitos, limita tamaño y tiempo de respuesta y pasa a Cloudflare ante indisponibilidad o texto inválido. Todos los candidatos atraviesan la misma validación de cifras, atribución, dirección y evidencias antes de llegar a la voz. El estado distingue preparado de conectado. Un guion sin enviar que esperaba exclusivamente Cloudflare puede reanudarse cuando el respaldo esté disponible, sin borrar cuotas, intentos ni peticiones de voz aceptadas.
3. [ ] Completar el acceso a la cuenta gratuita de Groq, comprobar su modalidad, crear la clave autorizada y verificar una ejecución real. El usuario autorizó la conexión. La sesión ya está abierta. La pantalla de planes confirma Free, 0 $, como Current Plan; límites observados del modelo: 30 solicitudes/minuto, 1.000/día, 8.000 tokens/minuto y 200.000/día, compartidos por organización. La clave WaCapital bot - guiones está preparada, pendiente de la confirmación final de su creación. No se contrató ningún plan ni se añadió tarjeta. La integración permanece desactivada hasta verificar la cuenta.
4. [x] Inspeccionar el último vídeo entregado: `31c77828255ef24eb86296bf87f1626c`, Tesla/SpaceX. Descargado del bot: 42,58 s, 1080 × 1920, pico de audio 0,824 y RMS 0,110. Se inspeccionaron seis fotogramas; no se afirma escucha del audio. La apertura era nominal, tres explicaciones superaban 28 palabras y el diseño repetía texto y oscurecía demasiado el metraje.
5. [x] Corregir guion y montaje nuevos. `conversational-news-v11` pide apertura con verbo, explicaciones conversacionales y un máximo objetivo de 120 palabras. Rechaza tres o más beats de más de 28 palabras. La composición v5 y `news-visual-v3` muestran más metraje original, empiezan a los 0,18 s, mantienen su velocidad y duración reales y reducen la sombra. Los subtítulos resaltan únicamente la palabra cuyos tiempos medidos están activos. No se repiten ni congelan clips para simular movimiento. Las pruebas visuales locales comprueban tamaño, zonas seguras y legibilidad; no constituyen una nueva entrega MP4 ni una medición de viralidad.
6. [x] Revisar la imagen real de NVIDIA sobre su informe 10-Q. El segundo panel contenía un robot en un centro de datos pese a las instrucciones negativas. Para nuevos pares de informes financieros se prioriza una foto de contabilidad revisada, servida desde los recursos del bot, con identificación de imagen de recurso. No representa el informe ni las cifras de NVIDIA. Se conservaron autor, procedencia y licencia. También se rebaja el peso de ubicaciones como «en EE. UU.» frente a actores nombrados; el caso Reserva Federal/Trump conserva a ambos protagonistas. Los planes congelados y aprobaciones previas no se sustituyen automáticamente.
7. [x] Corregir transporte de clips. Lectura hexadecimal acotada para caché y clips activos; escritura de clips en grupos de hasta 2,8 MB. Solo se marca listo después de confirmar todos los bloques. Un reintento con un archivo más corto elimina antes los restos parciales de esa escena. Se mantienen los archivos entregados y las solicitudes aceptadas.
8. [x] Estudiar el aviso D1. La captura indica 75 % de 5 millones de filas leídas en un ciclo cuyo reinicio era el 10/12/2026 00:00 UTC. No mide el consumo del día 11. Se localizaron comprobaciones de URL sin índice, búsquedas `LIKE` que recorrían `runtime` y recuentos completos del historial por cada noticia. Se añaden índices para URL, cola y orden temporal, se usan rangos `GLOB` en espacios de nombres fijos y se mantiene el contador de capacidad mediante cambios transaccionales de inserción y borrado. Las pruebas comprueban búsquedas indexadas, inicialización de bases existentes y exactitud con duplicados y borrados. Añade una escritura pequeña por noticia insertada/borrada a cambio de evitar recuentos repetidos del historial.
9. [x] Añadir medición limitada al diagnóstico privado existente. `database.reads` muestra `meta.rows_read` real de cuatro consultas fijas; no permite SQL libre ni expone contenido o secretos. No estima el saldo diario de la cuenta ni atribuye todo el aviso al bot.
10. [x] Comprobar sin generar los dos servicios Wan. El 11/12 ambos declaraban `RUNNING` y `/generate_video` respondía con el protocolo esperado. Esto prueba disponibilidad de la interfaz, no cuota GPU restante ni éxito de una generación. Ambos siguen compartiendo ZeroGPU.

## Referencias verificadas

- [Cloudflare: límite gratuito de D1 y errores al superarlo](https://developers.cloudflare.com/changelog/post/2026-09-01-d1-free-tier-limit-enforcement/).
- [Cloudflare: índices y filas leídas](https://developers.cloudflare.com/d1/best-practices/use-indexes/).
- [Cloudflare: ejemplo oficial de actualización mediante trigger](https://developers.cloudflare.com/d1/best-practices/retry-queries/).
- [Groq: límites del plan gratuito](https://console.groq.com/docs/rate-limits). La documentación indica límites por organización; deben verificarse en la cuenta conectada. No se promete producción ilimitada.
- [Foto contable de Tima Miroshnichenko](https://www.pexels.com/photo/businessman-man-woman-laptop-6693665/) y [licencia Pexels](https://www.pexels.com/license/).

## Pendiente operativo

Conectar Groq y verificar un vídeo nuevo de extremo a extremo con esa ruta. Medir el uso diario de D1 después del cambio requiere las métricas de la cuenta; los costes de consultas concretas y las pruebas de índices no demuestran por sí solos un ahorro diario porcentual. No se publican borradores automáticamente en redes.

## Comprobaciones finales

**571 pruebas completas superadas.** Revisión de secretos de los 41 archivos preparados superada. El diagnóstico real de D1 devolvió 2 filas leídas para la comprobación de URL, 2 para el espacio de nombres de vídeos pendientes, 5 para circuitos de imagen y 1 para capacidad del historial. El webhook de Telegram respondió con cero actualizaciones pendientes y sin último error.

Despliegue final **0.44.1**, identificador **b16e4674-55de-4830-b596-0e693a656334**. La comprobación de `/health` confirmó la versión activa.

La propuesta privada del panel corregido de NVIDIA se representó en el servicio desplegado y se inspeccionó: documento contable de recurso, sin robot ni generación de IA. La edición original se conservó. El pie social omite la atribución opcional de Pexels y conserva los créditos exigidos por otras licencias; autor y procedencia permanecen en los registros. Las composiciones nuevas de vídeo se verificaron localmente con metraje real; sigue pendiente una generación completa con el respaldo conectado.

## Actualización del 12/12/2026

La conexión pendiente de Groq se completó con la clave suministrada por el propietario, protegida mediante DPAPI y como secreto del Worker. Se verificaron respuestas 200 desde producción. La versión activa es 0.45.2 y la validación completa alcanza 585 pruebas. El diagnóstico anterior de 571 pruebas corresponde al despliegue del día 11.

El respaldo de metraje reanudó dos vídeos antiguos sin otro clic. Uno completó cinco clips y se entregó como borrador de 32,1 s, con 77 % de metraje real; se inspeccionó el MP4 y conserva audio y formato 1080 × 1920 a 30 fps. Su narración antigua contiene un superlativo no respaldado y no se considera aprobada editorialmente. La producción técnica ya está comprobada, pero siguen pendientes una edición narrativa corregida y tres muestras satisfactorias. El [plan actualizado](video-action-plan-2026-12-11.md) recoge los fallos observados y los siguientes pasos.
