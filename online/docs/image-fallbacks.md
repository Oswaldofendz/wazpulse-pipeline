# Imágenes y capacidad gratuita

Actualizado: 28 de noviembre de 2026. Política activa: free-only; coste adicional autorizado de imágenes: 0 €.

Cloudflare es el generador principal. El límite anterior de tres intentos diarios era un límite interno de WaCapital, no el cupo completo de Cloudflare. Se amplía a 30 intentos compartidos entre portadas y escenas. Cada imagen Flux.1 Schnell a cuatro pasos consume aproximadamente 57,6 neuronas: 30 imágenes equivalen a unas 1.728 neuronas frente a las 10.000 diarias gratuitas publicadas. Otros usos de IA también consumen neuronas; se conserva la política gratuita y el circuito que detiene llamadas ante una respuesta de cuota. No se activa un plan de pago.

Los carruseles reservan conjuntamente el cupo de todas las imágenes que faltan. Los intentos fallidos también cuentan. Se almacenan los resultados válidos para no repetir generaciones al renderizar cada lámina o preparar el mismo plan para otra plataforma. Tras un fallo o falta de cupo, el borrador queda pendiente: el respaldo de dibujos está retirado incluso si una configuración antigua conserva EDITORIAL_FALLBACK_ENABLED=true.

## Alternativas comprobadas

- **AI Horde:** respaldo gratuito habilitable, sujeto a disponibilidad de voluntarios y a sus condiciones. La integración excluye criptomonedas y blockchain; no se disimula el tema para eludir esa restricción. Mantiene su límite independiente de dos intentos diarios y una espera acotada. Si no completa la imagen, el trabajo queda pendiente.
- **Hugging Face Inference Providers:** la tabla oficial vigente indica que las cuentas gratuitas no reciben crédito mensual; requieren comprar crédito o suscribirse. No se configura como respaldo gratuito. Las referencias antiguas a 0,10 USD mensuales ya no coinciden con esa tabla.
- **Pollinations, Together y Stability:** existen adaptadores, pero están desactivados en la política gratuita y no tienen claves instaladas. No se anuncian como capacidad gratuita disponible.
- **Imagen y modelos de imagen de Gemini:** sus API consultadas no ofrecen un nivel gratuito para generación. Las promociones o interfaces web de consumo no constituyen una API gratuita para este bot.

No se incorporan claves públicas compartidas, pruebas de pago, navegación automatizada por generadores web ni servicios sin condiciones verificadas. Para usar una alternativa autenticada hay que disponer primero de su cuenta, condiciones y crédito gratuito vigente.

## Operación

GET /admin/image-providers informa de integraciones, límites y configuración sin exponer claves. El máximo de 30 corresponde solo al proveedor principal; los adaptadores autenticados mantienen sus límites independientes y el bloqueo free-only.

Las peticiones se registran antes del envío. Las respuestas perdidas no se reenvían automáticamente al mismo proveedor ese día. Cloudflare vuelve a comprobarse en el siguiente día UTC para imágenes pendientes. Telegram conserva su protección contra entregas duplicadas y la aprobación final sigue siendo humana.

Fuentes primarias:

- [Cloudflare: asignación gratuita y precios](https://developers.cloudflare.com/workers-ai/platform/pricing/).
- [Cloudflare: Flux.1 Schnell y parámetros](https://developers.cloudflare.com/workers-ai/models/flux-1-schnell/).
- [AI Horde: condiciones](https://aihorde.net/terms/).
- [Hugging Face: créditos de Inference Providers](https://huggingface.co/docs/inference-providers/pricing).
- [Pollinations: API vigente](https://gen.pollinations.ai/docs).
- [Google: precios de las API de imagen](https://ai.google.dev/gemini-api/docs/pricing/).
