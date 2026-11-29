# Cupos, recuperación y voces

Revisión: 29 de noviembre de 2026. Política activa: 0 € de coste adicional. La versión 0.19.0 unifica y amplía la [recuperación de imágenes](image-recovery.md).

## Rutas activas

| Material | Primera opción | Alternativas | Cupo compartido |
| --- | --- | --- | --- |
| Imágenes | Cloudflare Flux | Z-Image Turbo, después Flux en HF; Horde para noticias permitidas | Los dos modelos HF comparten ZeroGPU; Horde es independiente y excluye cripto |
| Voz | Qwen3 Voice Design, español conversacional | Kokoro español en CPU, después Aura 2 Estrella | Kokoro CPU no utiliza los minutos de ZeroGPU; Aura comparte Neurons con el resto de Cloudflare |
| Movimiento | Wan 2.2, cinco planos de la noticia | Se conserva un adaptador experimental desactivado | Otro Space ZeroGPU no concede minutos adicionales |

La prueba real del 29/11 generó un WAV de 598.060 bytes con Kokoro en CPU. La demo pública de Qwen Flash y el candidato Wan Preview fallaron; no se activan ni se anuncian como servicios disponibles. El adaptador de vídeo permanece detrás de `VIDEO_MOTION_BACKUP_ENABLED=false`. LTX también se investigó; se encontraron demos detenidas o con errores, por lo que no se conecta sin validar primero una generación real. Ningún servicio comunitario se presenta como ilimitado ni con disponibilidad garantizada.

`VIDEO_CPU_VOICE_ENABLED=true` activa el respaldo de voz comprobado. Se envía el guion completo validado a la API pública de Kokoro, con una voz española fija y velocidad normal. No se envía la clave de Hugging Face a ese servicio. El código de su Space publica licencia MIT y su modelo deriva de Kokoro; la integración consume su API, sin copiar su implementación. La voz principal conserva dirección expresiva, variación de entonación y pausas naturales, sin imitar a una persona real. La voz utilizada queda guardada en cada edición.

## Contabilidad correcta

Cloudflare ofrece 10.000 Neurons diarios compartidos entre modelos; reinicia a las 00:00 UTC. Los límites locales de 30 imágenes, 12 imágenes HF, una nueva edición de vídeo, seis guiones y cuatro locuciones son topes de protección, no saldos de Neurons ni segundos GPU. Las pruebas explícitas de guion tienen un máximo de dos llamadas dentro del tope total de seis, para reservar al menos cuatro a producción. Un guion válido se reutiliza para la misma noticia, fuente y estructura, y se vuelve a validar antes de hacerlo. Las revisiones sin cambios pueden recuperar también guiones guardados antes de esta actualización. La voz tiene además un límite de caracteres; terminar una cuota interna no implica que el proveedor esté agotado.

Imágenes, voz Qwen y clips HF comparten el mismo presupuesto ZeroGPU de la cuenta. Un agotamiento confirmado por cualquiera de ellos cierra el circuito común. Se respeta el plazo indicado por el servicio; un aviso `00:00:00` recibe al menos un minuto de espera. Un fallo de modelo abre solo su circuito temporal. Un HTTP 429 aislado no se confunde con un límite diario de Neurons.

La lectura exacta del saldo ZeroGPU exige un permiso de lectura de facturación que la clave mínima actual no tiene: la prueba devolvió 403. No se amplían permisos ni se muestra un saldo inventado. El diagnóstico protegido `GET /admin/media-quotas` informa de contadores locales, rutas activas, circuitos y próxima renovación conocida, con saldo real desconocido expresamente indicado. No contiene claves, correo, nombre de cuenta ni materiales privados.

## Fallos recuperados

- El cambio de día conserva los identificadores de trabajos que aún se están consultando.
- Un error confirmado durante la generación inmediata de una imagen se guarda como fallo, con espera correspondiente; no queda marcado como pendiente.
- Una lectura interrumpida después de guardar el identificador conserva la solicitud; no empieza otra generación por haber perdido esa lectura.
- Los rechazos confirmados de HF pueden volver a intentarse después del enfriamiento, dentro del tope diario. Las solicitudes asíncronas sin confirmación conservan una protección de 24 horas, incluso al cruzar medianoche. Las generaciones síncronas de Cloudflare utilizan ahora reintentos acotados y el mismo presupuesto global que las nuevas imágenes.
- Una verificación de cuenta temporalmente fallida no cambia silenciosamente a modo anónimo; vuelve a comprobarse después de cinco minutos.
- Los intentos de Horde no bloquean una noticia para siempre, y una cola cancelada o fallida libera su estado de espera. Se mantienen sus restricciones de contenido y los límites diarios.
- Los reintentos de imágenes utilizan la disponibilidad conocida; no se aplazan siempre hasta medianoche.
- El audio ya generado y los clips terminados se conservan para recuperación. La cuota de texto o transcripción de Cloudflare puede reanudarse en su renovación sin volver a sintetizar la voz.
- La entrega incierta a Telegram nunca se reenvía automáticamente. Revisión y publicación siguen siendo decisiones del usuario.

Los planos siguen usando la noticia y el detalle concreto como contexto, una acción física clara, continuidad de objetos y anatomía y cámara moderada. No se sustituyen por iconos ni por fotografías con zoom. El montaje conserva el formato vertical, la voz continua, los subtítulos medidos, el logo y la identificación de IA. Esta revisión mejora continuidad y recuperación; no demuestra por sí sola un aumento de retención o viralidad.

## Fuentes primarias

- [Cloudflare: asignación diaria y renovación](https://developers.cloudflare.com/workers-ai/platform/pricing/).
- [HF: ZeroGPU compartido](https://huggingface.co/docs/hub/en/spaces-zerogpu).
- [HF: lectura del saldo y permiso requerido](https://huggingface.co/docs/huggingface_hub/en/guides/manage-spaces#track-your-zerogpu-quota).
- [Kokoro español: API, voces e implementación](https://huggingface.co/spaces/leonelhs/kokoro-tts-spanish/blob/main/app.py).
- [Kokoro-82M: modelo](https://huggingface.co/hexgrad/Kokoro-82M).
