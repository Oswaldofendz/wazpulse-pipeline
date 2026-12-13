# Producción y formato de vídeo — 0.37.0

## Tarea 1: bloqueo diario y recuperación

- [x] Identificar el origen del aviso: el flujo moderno imponía dos vídeos iniciados al día, antes de preparar guion o probar proveedores. Un intento consumía la reserva aunque no terminase.
- [x] Retirar ese techo del flujo de movimiento. Los contadores `motion_budget` quedan como observación; no son cuotas disponibles del proveedor.
- [x] Retirar los topes globales de seis guiones, cuatro voces/1.200 caracteres y cuatro sincronizaciones. Mezclaban recursos independientes y detenían toda la producción.
- [x] Conservar serialización, reservas de almacenamiento, circuitos por proveedor y las solicitudes de voz cuya respuesta no está confirmada.
- [x] Limitar cada etapa de cada trabajo a tres intentos por hora. Un guion defectuoso deja avanzar otros trabajos. Los fallos transitorios de texto y sincronización se revisan en un minuto; una voz pendiente se consulta por su identificador sin volver a enviarla.
- [x] Recuperar automáticamente las esperas antiguas por esos límites internos. No modificar entregas, aprobaciones ni esperas reales de proveedores. No reiniciar contadores gastados.
- [x] Reutilizar clips de archivo ya preparados durante siete días entre trabajos, con identidad del recurso, recorte y versión de codificación. Archivos parciales o corruptos se rechazan. La caducidad de esta copia no borra el original entregado.
- [x] Priorizar el montaje ya preparado y la consulta de voces pendientes sobre nuevas solicitudes.
- [x] Probar tres trabajos completos consecutivos el mismo día, incluso con la antigua configuración de un vídeo diario; comprobar que los tres llegan a archivo preparado.
- [x] Corregir el fallo real de archivos largos: guardar y leer el MP4 en grupos de hasta 2,8 MB de datos, sin superar el límite de serialización RPC de D1. Confirmar todos los fragmentos antes de marcarlo como listo y eliminar cualquier cola antigua sobrante.
- [x] Recuperación acotada de los trabajos afectados por ese error, conservando voz y escenas; no se reinician los contadores de proveedores ni se modifican entregas confirmadas.
- [x] Añadir una programación independiente para vídeo cada dos minutos, para que las alertas de noticias no puedan aplazarlo continuamente. Sus doce consultas de arranque quedan dentro del presupuesto independiente de cincuenta. El avance administrativo también comprueba archivos pendientes de entrega.

Los servicios gratuitos siguen teniendo límites reales. Cloudflare incluye diez minutos diarios de navegador y sus modelos de IA comparten Neurons; cambiar de modelo de Cloudflare no crea una cuota independiente. Qwen y Wan comparten ZeroGPU; Kokoro CPU usa otro recurso. La caché reduce preparación repetida, pero el montaje final continúa dependiendo del navegador de Cloudflare. No se ha añadido un renderizador independiente ni se promete producción ilimitada. Un límite real de tiempo de navegador conserva guion, voz y clips para continuar, en lugar de consumir reintentos o regenerarlos. [Precio y límites oficiales de Browser Run](https://developers.cloudflare.com/browser-run/pricing/).

## Tarea 2: referencia y nueva edición

Se revisaron las composiciones de los vídeos de Bitcoin, XRP/SWIFT y sectores de la cuenta solicitada, y el texto público de un formato de tres indicadores. Las reproducciones posteriores pidieron verificar la edad. No se ha podido confirmar por el audio qué voz usa el creador ni identificar su editor. No se atribuye CapCut, After Effects, ElevenLabs u otra herramienta sin pruebas.

Referencias: [Bitcoin](https://www.tiktok.com/@tradingempire.es/video/7714067611063045415), [XRP/SWIFT](https://www.tiktok.com/@tradingempire.es/video/7714450405110910241), [sectores](https://www.tiktok.com/@tradingempire.es/video/7714784980475464999), [indicadores](https://www.tiktok.com/@tradingempire.es/video/7710353074476404001).

Parámetros aprovechables: una portada legible, un protagonista reconocible, cambios de composición vinculados a ideas, cifras grandes, conexiones visuales entre entidades y subtítulos breves. La cantidad de seguidores o visualizaciones no demuestra qué elemento causó el resultado. No hay datos propios de retención o publicaciones para afirmar una mejora medida de viralidad.

- [x] Elegir una estructura según los datos: noticia explicada, afirmación/contexto, comparación, cronología o lista de evidencias completas. Un titular «diez cosas» sin sus diez contenidos no se convierte en una lista inventada.
- [x] Edición v8 con metraje a pantalla completa, números literales destacados, relaciones entre entidades y cierre visual. Se conserva compatibilidad con los vídeos anteriores.
- [x] El guion puede llegar a 140 palabras/1.100 caracteres y 52 segundos cuando haya evidencia suficiente. No se rellena una fuente corta para alcanzar esa duración.
- [x] Mantener español, cifras, condicionales, nombres y evidencias. Admitir que un experto nombrado encabece su valoración, sin sustituirlo forzosamente por el activo.
- [x] Comunicar al corrector el índice de la frase rechazada y la corrección necesaria, además de las mediciones de longitud.
- [x] Evitar un titular inglés en el aviso inicial cuando el artículo enriquecido conserva su idioma original. La portada final procede del guion validado.
- [x] Muestra local con materiales propios existentes: 1080 × 1920, 30 fps, H.264/AAC; verificación de imagen, miniatura y nivel de audio. Esta comparación inicial reutiliza una voz anterior; no se presenta como una voz nueva.

La producción utiliza gráficos originales, logos y retratos identificados, metraje con licencia y voz sintética declarada. No se copian escenas, música, textos ni identidad vocal del creador de referencia. Los recortes de archivo y atribuciones exigidas por sus licencias permanecen visibles.

## Validación de la muestra nueva

El corrector produjo un candidato válido tras señalar la atribución que faltaba. La muestra final usa una revisión editorial de 117 palabras sobre la instantánea del artículo recuperada por el bot, con evidencia vinculada a cada frase. Esa instantánea indica una caída del 12%; no se ha cambiado el post anterior ni reutilizado su cifra del 11%.

La voz nueva fue confirmada como `qwen-natural-es`, con sincronización de 117 palabras por reconocimiento del audio. La muestra verificada dura 47,552 segundos, usa H.264/AAC a 1080 × 1920 y 30 fps, y ocupa 7.191.880 bytes. El montaje alterna unos 21,7 segundos de metraje con 25,8 de gráficos nuevos. El primer sonido llega a 0,086 segundos; pico 0,819 y RMS 0,102. La miniatura mide 180 × 320. Se revisaron cinco momentos del vídeo y se corrigió un desbordamiento de texto que solo aparecía con la explicación larga.

Las pruebas incluyen un archivo de más de siete megabytes, con límites explícitos de tamaño para las operaciones de lectura y escritura, además de la recuperación y la programación independiente. El control de publicación manual sigue vigente.

## Resultado en producción

Después de la corrección RPC, el bot generó y guardó el MP4 completo: 47,552 segundos, 1080 × 1920/30 fps, H.264/AAC y 5.730.136 bytes. Se descargó por el acceso de propietario y se verificaron de nuevo audio y cinco fotogramas. No se regeneraron el guion, la voz ni las escenas para recuperar el trabajo.

Telegram no confirmó el envío directo dentro de los 45 segundos anteriores. El aviso alternativo con enlace de descarga sí quedó confirmado como enviado; el archivo permanece guardado y accesible. Los envíos siguientes disponen de una ventana acotada de 120 segundos, manteniendo el tamaño máximo de 10 MB. Una entrega incierta no se repite automáticamente. El estado de propietario muestra también si el aviso alternativo fue confirmado.

Validación final: 493 pruebas superadas. Publicación de código 0.37.0, con las dos programaciones configuradas. No se han contratado servicios ni activado publicación automática en redes.
