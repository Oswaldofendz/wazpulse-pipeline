# Botón de vídeo y llegada de noticias

## Corrección de solicitudes nuevas: 1 de diciembre de 2026

La investigación en producción confirmó que las pulsaciones llegaban y terminaban de procesarse, pero dos validaciones impedían guardar trabajos nuevos. Una noticia de Bitcoin disponía de titular y extracto originales con varios datos, mientras el carrusel solo contenía una lámina y había marcado su titular como demasiado largo. El vídeo exigía aprobar esa maquetación antes de usar la fuente. Después de separar esos requisitos apareció un segundo bloqueo: la base ocupaba unos 76 MB y la reserva de vídeo de 30 MB no cabía bajo el tope interno de 100 MB.

En la versión 0.24.0, el formato narrado puede preparar sus referencias desde el titular y extracto originales cuando el carrusel no cumple su formato. Las referencias son entradas para el guion y las imágenes, no láminas de relleno. Se rechazan extractos ausentes, repetidos, promocionales o genéricos y se conservan las comprobaciones de cifras, atribución, negación y fecha. Los rótulos breves en español proceden del guion validado; no se exige que el titular original cumpla el ancho de un carrusel.

El montaje también utiliza el rótulo breve validado del primer beat como título visible de apertura. El titular completo se conserva en los metadatos, evitando que un texto largo vuelva a bloquear la codificación después de generar los clips.

El tope interno de almacenamiento es ahora 450 MB, con 50 MB de margen respecto al [máximo gratuito oficial de 500 MB por base de D1](https://developers.cloudflare.com/d1/platform/limits/). Se mantiene la reserva de 30 MB por trabajo de vídeo, la pausa ante medidas desconocidas y la limpieza existente. `/admin/storage-status` distingue la pausa de imágenes de la de vídeos. No se contrató otro plan ni se cambió el límite diario de producción.

También se detectó una respuesta factual rechazada por tener una apertura de cuatro palabras. Las aperturas concretas pueden tener desde cuatro palabras; el desarrollo conserva su mínimo de siete y el resto de límites. Una respuesta guardada que pasa la validación completa tras una actualización se recupera localmente, incluso si espera por un presupuesto de texto agotado, sin reiniciarlo ni pedir otra generación. Los guiones que aún incumplen los controles siguen rechazados.

Toda pulsación deja un resultado privado en `video_request:ID`. Los rechazos anteriores a crear el trabajo dejan ahora una explicación persistente en Telegram, con separación de avisos repetidos. `/admin/video-status` incluye las últimas pulsaciones, la fuente disponible, el control del carrusel, la base de las referencias de vídeo y el resultado guardado. Son diagnósticos protegidos del propietario. El material privado del guion también conserva el motivo y la respuesta rechazada para investigar una validación. Un aviso inicial incierto se diferencia de un vídeo terminado cuya entrega no se confirmó.

Un guion rechazado cede su turno durante un minuto antes de otro intento. Así, las demás noticias pueden avanzar antes de que un trabajo defectuoso consuma todo el presupuesto compartido. Los límites diarios y sus contadores se conservan.

La investigación recuperó las dos solicitudes que estaban sin trabajo. La situación de generación y entrega se registra por separado: añadir un vídeo a la cola no significa que el MP4 esté terminado ni confirma su entrega en Telegram.

La comprobación real también encontró una respuesta de subtítulos con una frase corta duplicada y tiempos superpuestos. La sincronización elimina únicamente duplicados de hasta cuatro palabras con las mismas palabras y marcas de tiempo próximas; otros retrocesos, tiempos inválidos y transcripciones incompatibles siguen rechazados. Las cifras de los subtítulos se comparan con su forma pronunciada en español y se agrupan de nuevo bajo el texto numérico original. No se sustituye el audio ni se cambia el motor de voz para esta reparación.

Una respuesta de transcripción se conserva temporalmente, limitada a 45 KB y vinculada al hash del audio, para ajustar su interpretación sin otra solicitud al proveedor. Se reutiliza como máximo durante 24 horas y se libera al completar la sincronización. Una recuperación manual de una validación confirmada puede reanudar el trabajo conservando la voz; no libera esperas por solicitudes inciertas ni reinicia contadores. El presupuesto de sincronizaciones cuenta solicitudes reales, no correcciones locales.

Validación de esta revisión: 358 pruebas automatizadas aprobadas, incluidas las noticias que dispararon el problema, respuesta persistente al rechazo, reserva de vídeo, apertura breve, recuperación sin otra llamada de texto, sincronización de cifras, duplicados con tiempos superpuestos, conservación de audio y reparto de turnos entre noticias. La respuesta real de subtítulos se reparó con el audio original. El vídeo recuperado completó tres escenas y un MP4 de 17,57 segundos y 4.075.542 bytes; Telegram confirmó su entrega y quedó pendiente de revisión humana. La segunda solicitud conservó su espera por el presupuesto diario agotado hasta el 2 de diciembre a las 00:00 UTC; no se presentó como un MP4 terminado.

## Historial del 30 de noviembre

Revisión: 30/11/2026, versión 0.21.3. Mantiene los servicios gratuitos y la publicación manual.

## Respuesta al crear un vídeo

El diagnóstico confirmó que las pulsaciones llegaban a Telegram y se procesaban, pero volver a pedir un vídeo existente no mostraba su resultado. Ahora el botón responde con la etapa real de esa edición, su espera por un límite interno o el motivo por el que no puede empezar. Para una edición existente se añade un aviso breve en respuesta a la tarjeta pulsada; los avisos iguales se separan al menos 90 segundos. No crea otra edición ni gasta generación por repetir el botón. Un estado de entrega incierto conserva sus protecciones.

También se confirmó el error de producción `LIKE or GLOB pattern too complex` al buscar intentos antiguos del generador de respaldo. D1 admite [patrones de un máximo de 50 bytes](https://developers.cloudflare.com/d1/platform/limits/); las claves reales eran más largas. La búsqueda utiliza ahora un intervalo de claves y un sufijo literal. La recuperación de vistas previas utiliza también un intervalo, sin el patrón largo. Las pruebas emulan este límite, que SQLite local normalmente no impone.

Una edición detenida por ese error concreto puede volver a la fase de referencias, conservando narración, imágenes y contadores. Volver a pulsar su botón permite esa recuperación. Las entregas inciertas y las ediciones ya aprobadas conservan sus bloqueos.

Las referencias de vídeo pedían anchura y altura a Cloudflare Flux.1 Schnell, cuyo [contrato admite solo prompt y pasos](https://developers.cloudflare.com/agents/models/pi-ai/#generate-images). Ahora se envían únicamente esos campos; las dimensiones solicitadas permanecen en el material para los proveedores que sí las admiten. Un intento antiguo fallido con esos parámetros puede recibir una sola corrección inmediata de entrada, conservando el máximo de tres intentos por imagen y todos los contadores consumidos.

## Noticias recientes cuando no hay alertas urgentes

El monitor urgente conserva sus filtros. La vía de análisis tenía cuatro llamadas ordinarias y dos reservadas para prioridad alta; si los cuatro análisis ordinarios descartaban sus artículos y ninguna noticia cumplía los filtros urgentes, podían existir titulares recientes sin enviar.

Cuando esa reserva impide otro análisis, una vía separada prepara un titular de fuente validada: como máximo cuatro al día, con dos horas entre preparaciones, y siempre dentro del límite compartido de avisos. Selecciona noticias todavía sin analizar de las últimas seis horas y favorece información económica y de mercados. Excluye opiniones, consejos, previsiones y enlaces fuera de las fuentes permitidas. No recupera artículos que el análisis ya descartó.

Los titulares se traducen con el servicio gratuito ya conectado o se conservan si la fuente es BBC Mundo. La traducción utiliza su presupuesto compartido existente de 24 llamadas diarias; un fallo espera 15 minutos antes de reintentarse y una traducción terminada se guarda para reutilizarla. No se incrementa el límite de análisis del backend ni se reinician sus contadores.

La tarjeta dice «NOTICIA RECIENTE», incluye fecha, hora y enlace a la fuente. No recibe una puntuación editorial inventada ni la etiqueta «ÚLTIMA HORA». Llega para revisión humana; no aprueba ni publica una noticia en redes.

## Comprobación y diagnóstico

`GET /admin/operations-status` requiere la clave del propietario. Comprueba el estado del webhook, recuentos y acciones de la bandeja, noticias recientes, bloqueos activos y cupo de titulares. Omite claves, identidad del usuario, textos privados de las actualizaciones y direcciones del webhook. Una caída del sondeo de Telegram no oculta los datos de la cola.

Las ejecuciones automáticas registran las etapas y sus estados para detectar dónde dejan de avanzar, sin guardar titulares, claves o contenido de mensajes en esos registros.

Validación: 308 pruebas completas; el recorrido de monitor más entrega de un titular utiliza 38 de las 50 consultas permitidas por invocación en la prueba. Se comprueban respuesta al botón repetido sin otra generación, separación de avisos, límites compartidos, pausa de traducción, antigüedad, exclusión de consejos, acceso privado al diagnóstico y recuperación de imágenes y vistas previas con el límite real de patrones de D1.
