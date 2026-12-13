# Plan de mejora y verificación

1. **Auditar la última entrega y los recursos disponibles. Completado.** El último vídeo consultado llegó a revisión, con Jorge confirmado y tres clips. Su guion mezcló un porcentaje del titular con el periodo del extracto. La noticia completa distingue valor en dólares y cantidad de BTC. También apareció una apertura de 35 palabras y una repetición al cerrar. No se modifica la entrega anterior.
2. **Corregir controles de guion y procedencia. Activado en 0.47.9 para solicitudes nuevas.** Se activan `VIDEO_SCRIPT_V13_ENABLED`, `GROQ_STRUCTURED_OUTPUT_ENABLED` y `VIDEO_SCRIPT_GUARDS_ENABLED`; los flags permiten volver a la configuración anterior. Los rótulos editoriales dejan de ser evidencia adicional; se conservan únicamente los hechos originales. Los porcentajes se contrastan con sus periodos y, en comparaciones explícitas compatibles, con sus saldos. No se calculan cifras para publicar: una contradicción se rechaza para corregirla. La lectura admite cifras habladas y separadores tipográficos de miles; estos últimos solo se normalizan cuando el valor existe en la fuente. Una empresa identificada en el titular puede protagonizar una noticia sobre Bitcoin sin que el catálogo de activos la desplace. La apertura escrita tiene un máximo de 18 palabras. Las cachés distinguen la política nueva. La segunda revisión factual sigue siendo obligatoria, con temperatura cero. Se corrigió una recuperación de borradores que la omitía; ahora retoma esa revisión sin regenerar el guion. «Presupuesto» deja de confundirse con «supuesto».
3. **Separar cupos reales de montaje, texto y generación. Activado y contrastado.** El estado de medios incorpora el uso real de Browser Run y distingue frecuencia, concurrencia y agotamiento diario. Informa expresamente de que solo hay un montador independiente conectado. La autorización explícita de apertura del proveedor tiene prioridad sobre el temporizador; cuando deniega una apertura y comunica una espera de hasta tres segundos, se espera y comprueba una sola vez. Esto evita esperas innecesarias sin eludir el límite diario ni los rechazos reales. El catálogo estático utiliza navegador únicamente si falta el recurso preparado. No se reinician contadores del proveedor.
4. **Probar otra noticia y conservar el audio aprobado. Completado.** Muestras privadas `quality` y `quality-footage`, con resultados ficticios de Nube Clara. La segunda copia dentro de D1 exactamente el guion, el audio y los subtítulos de la primera. Una comprobación de SHA-256 confirmó que los dos audios son idénticos: 196.848 bytes. La voz real es Jorge de Edge, es-MX, con su ajuste aprobado de +20 % y sin aceleración posterior. No se activan la voz equilibrada ni el tratamiento experimental de audio. Los servidores mencionados expresamente tienen prioridad sobre la cantidad invertida; las previsiones de ingresos admiten planos de documentos, sin confundirlas con previsiones meteorológicas ni servidores públicos. Se inspeccionaron los encuadres y subtítulos de ambas muestras. No se enviaron al bot ni se publicaron.
5. **Montaje independiente gratuito. Sin conectar.** La cuenta de Hugging Face está conectada, es gratuita, fue creada el 28 de noviembre y no tiene Spaces propios. La documentación vigente exige suscripción para crear Docker/CPU; los Spaces ZeroGPU gratuitos exigen cuenta verificada con más de 30 días. No se ha contratado un plan, creado otro usuario para evadir límites ni presentado modelos de una misma cuota como respaldos independientes. Render ofrece una instancia gratuita con 512 MB y suspensión por inactividad, pero aún no hay conexión ni prueba de capacidad adecuada para este montaje. Se conserva como alternativa por evaluar, no como respaldo operativo.

## Prueba de diagnóstico

El caso de depósitos se probó de forma acotada con Groq, sin volver a sintetizar ni generar imágenes. Las pruebas detectaron un formato numérico válido rechazado y una continuación no documentada. Tras corregir el formato y el requisito de cierre, un borrador de 53 palabras, apertura de 13, superó los controles estructurales y la revisión factual nativa estricta. Eso acredita el control de hechos; no demuestra que todos los cierres sean ya buenos ni que el guion vaya a ser viral.

La primera muestra financiera también detectó una comparación añadida («a diferencia de otras firmas») que el revisor de IA había aceptado. Se añadió un control determinista para esa comparación sin respaldo. La muestra revisada superó los controles y la revisión factual antes de producir su voz; la comparación visual posterior reutilizó esa narración, sin más solicitudes de guion, voz ni alineación.

## Resultado medido

Ambas comparaciones financieras duran 31,07 s, con MP4 H.264/AAC, 1080 × 1920 y 30 fps. La versión visual revisada ocupa 6.061.362 bytes, contiene 932 fotogramas de salida y cuatro clips sin claves repetidas.

| Medición | Primera selección | Selección revisada |
|---|---:|---:|
| Metraje ilustrativo con movimiento | 14,87 s | 19,87 s |
| Gráficos | 16,20 s | 11,20 s |
| Proporción de metraje | 48 % | 64 % |
| Mayor tramo seguido de gráficos | 14,67 s | 8,27 s |

El montaje revisado terminó en Cloudflare con 27,35 s de codificación y 29,67 s de sesión medidos como tiempo de pared. No son segundos facturados por el proveedor. En [GitHub](https://github.com/Oswaldofendz/wazpulse-pipeline/actions/runs/49135033979) pasaron 633 pruebas, la integridad del catálogo y una codificación real de integración de 369 fotogramas en Linux, sin secretos. Las comprobaciones de GitHub se destinan al software, no al montaje de vídeos del bot.

## Pendientes concretos

- Conectar y comprobar un segundo montador gratuito independiente, respetando los requisitos de cuenta y recursos. No existe aún respaldo operativo del montaje final.
- Reducir el tramo final de gráficos de 8,27 s y mejorar los cierres sin añadir hechos. El cierre de esta muestra explica que los datos son simulados; no representa un cierre editorial definitivo para noticias reales.
- Ampliar el metraje pertinente para más temas y comparar narraciones a oído. La dirección por bloque todavía no cambia la prosodia por segmento; los metadatos de tono no equivalen a SSML expresivo.
- Medir resultados de publicaciones reales cuando haya datos de rendimiento. Las puntuaciones actuales de selección visual son reglas editoriales, no probabilidades de viralidad.

## Referencias comprobadas

- [Artículo que distingue valor y BTC](https://www.coindesk.com/business/2026/12/12/bitcoin-staking-pioneer-babylon-sees-deposits-plunge-92-in-17-days-as-kraken-exits).
- [Creación de Spaces y requisitos de plan](https://huggingface.co/docs/huggingface_hub/guides/manage-spaces).
- [Condiciones gratuitas de ZeroGPU](https://huggingface.co/docs/hub/en/spaces-zerogpu).
- [Limitaciones de Render gratuito](https://render.com/docs/free).
- [Campos de autorización de Browser Run](https://developers.cloudflare.com/browser-run/playwright/).

Los controles deterministas son conservadores y limitados: no sustituyen la comprensión semántica del revisor, no resuelven identidades desconocidas de forma infalible y no convierten unidades o periodos de calendario por su cuenta. Una noticia escasa puede requerir más evidencia y un vídeo más breve.
