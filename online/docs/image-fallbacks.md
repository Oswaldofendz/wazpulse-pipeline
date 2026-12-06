# Imágenes y capacidad gratuita

Actualizado: 29 de noviembre de 2026. Política activa: free-only; coste adicional autorizado: 0 €.

La cadena automática es Cloudflare → Hugging Face ZeroGPU → AI Horde cuando el contenido cumple sus condiciones. Cada solicitud incluye el titular, el extracto y el detalle de la lámina. Todas las imágenes deben estar listas antes de entregar el carrusel; no se rellena con iconos o plantillas. Los resultados válidos se guardan para no regenerarlos al renderizar o recuperar una entrega.

Cloudflare tiene un máximo interno de 30 intentos diarios compartidos entre portadas y escenas. Flux.1 Schnell a cuatro pasos consume aproximadamente 57,6 neuronas por imagen: 30 equivalen a unas 1.728 de las 10.000 gratuitas publicadas. Otros usos consumen neuronas; el circuito detiene llamadas si se recibe una respuesta de cuota. Portadas, carruseles y referencias de vídeo usan ahora el mismo control de intentos; los carruseles aprovechan los huecos restantes sin superar el presupuesto. Véase [recuperación automática](image-recovery.md).

## Respaldo de Hugging Face

ZeroGPU es distinto de la API de pago Inference Providers. Usa las API públicas de Spaces con un máximo interno de 12 intentos diarios de imagen. Z-Image-Turbo es la primera opción por su menor reserva de GPU; Flux.1 Schnell es el modelo alternativo. Ambos comparten la cuota de la cuenta y no se presentan como proveedores independientes.

ZeroGPU publica dos minutos de GPU diarios para visitantes y cinco para cuentas gratuitas, renovados 24 horas después del primer uso. Los vídeos y la voz Qwen también consumen ese presupuesto. La nueva [coordinación de cupos y voz CPU](media-reliability.md) comparte los avisos de agotamiento entre esas rutas. No garantiza disponibilidad continua ni un número fijo de imágenes. La tabla actual de Inference Providers no incluye crédito mensual para cuentas gratuitas; no se configura ese servicio.

La clave se verifica antes de usarla. Solo se permiten cuentas personales no PRO para evitar consumo adicional de pago. Se transmite exclusivamente a los hosts fijos del servicio y a whoami-v2; se guarda como secreto de Cloudflare y en almacenamiento cifrado de Windows. No se registra la clave, el correo ni la identidad en la base de datos.

Se comprobó en producción un carrusel completo de tres imágenes de una noticia cripto mediante Z-Image-Turbo, sin generaciones de Cloudflare. Las tres quedaron listas y Telegram confirmó su entrega para revisión humana. La aprobación final y la publicación siguen separadas.

La API devuelve un identificador y una pista de réplica. Esa pista en la URL no garantiza afinidad desde Cloudflare: se observó un cambio de servidor al leer una referencia de vídeo. HF_PERSISTENT_CONNECTION_ENABLED activa una conexión TLS verificada con HTTP keep-alive para iniciar, consultar y descargar una generación, sin consumir tiempo del navegador. La autenticación de Spaces sigue x-hf-authorization como el cliente oficial de Gradio; la comprobación de identidad en el Hub utiliza Authorization. Las sesiones y archivos de una réplica incorrecta se recuperan con lecturas acotadas, sin iniciar otra generación. Una respuesta de inicio perdida conserva una protección de 24 horas. Un rechazo confirmado sí puede reintentarse después del enfriamiento y dentro del límite diario. Los circuitos distinguen cuenta y visitante para no heredar una cuota anónima agotada al conectar la cuenta.

## Otros adaptadores

- AI Horde tiene un límite independiente de 12 intentos diarios y depende de voluntarios. Sus condiciones excluyen criptomonedas y blockchain; la integración respeta esa restricción. Para noticias cripto, Hugging Face es el respaldo elegible.
- Pollinations, Together y Stability tienen adaptadores, pero permanecen desactivados con free-only. No se instalaron claves ni se compró crédito. No se anuncian como tres generadores gratuitos disponibles.
- Los dibujos están retirados incluso si una configuración antigua conserva EDITORIAL_FALLBACK_ENABLED=true.

No se usan claves compartidas, pruebas que exijan pago ni automatización de interfaces de consumo para eludir límites. Los intentos fallidos cuentan. Si todos los servicios elegibles agotan su cuota, el bot conserva lo preparado y reanuda las generaciones al renovarse; no inventa una imagen completada.

GET /admin/image-providers informa de modelos, límites y configuración sin claves. POST /admin/hf-account devuelve solo el estado de uso gratuito. Ambos requieren autenticación. Las entregas inciertas de Telegram siguen protegidas contra duplicados.

Fuentes primarias:

- [Cloudflare: asignación gratuita](https://developers.cloudflare.com/workers-ai/platform/pricing/).
- [Cloudflare: Flux.1 Schnell](https://developers.cloudflare.com/workers-ai/models/flux-1-schnell/).
- [ZeroGPU y cuotas](https://huggingface.co/docs/hub/en/spaces-zerogpu).
- [Spaces como API](https://huggingface.co/docs/hub/en/spaces-api-endpoints).
- [Cliente oficial de Gradio](https://github.com/gradio-app/gradio/blob/main/client/python/gradio_client/client.py).
- [Z-Image-Turbo y licencia Apache 2.0](https://huggingface.co/Tongyi-MAI/Z-Image-Turbo).
- [API pública de Flux Schnell](https://huggingface.co/spaces/black-forest-labs/FLUX.1-schnell/blob/main/app.py).
- [AI Horde: condiciones](https://aihorde.net/terms/).
- [Inference Providers: precios](https://huggingface.co/docs/inference-providers/pricing).
