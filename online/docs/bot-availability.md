# Botón de vídeo y llegada de noticias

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
