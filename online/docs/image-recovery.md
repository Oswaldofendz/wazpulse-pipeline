# Recuperación automática de imágenes

Revisión: 29 de noviembre de 2026; versión 0.19.0. Política: free-only.

## Causas encontradas

La incidencia no demostraba agotamiento general de las IA. En el registro real de una lámina, `provider=horde` coexistía con un identificador cuyo formato pertenecía a Hugging Face. Cambiar de proveedor no borraba siempre el identificador anterior. A esto se sumaban cuatro problemas de control:

1. Carruseles y portadas tenían caminos separados para generar con Cloudflare. Un fallo temporal podía retirar esa opción hasta el día siguiente aunque quedaran intentos internos.
2. Una cola terminada podía descartarse por haber vencido su plazo local, antes de consultar si ya existía un resultado descargable.
3. Se elegía siempre la primera lámina pendiente; un bloqueo de esa lámina podía impedir avanzar a otras. También se priorizaba por antigüedad de noticia sin considerar el último aplazamiento.
4. La recuperación comprobaba todos los formatos de la noticia conjuntamente: una portada de X ya aprobada podía impedir despertar el TikTok todavía sin entregar. Los avisos antiguos conservaban además su espera hasta medianoche.

El plazo local de 15 segundos para Cloudflare también podía clasificar como fallida una generación lenta. El registro antiguo no permite atribuir con certeza a ese plazo el primer fallo de la incidencia.

## Un solo camino de generación

`image-primary.js` controla portadas, láminas y referencias de vídeo. Guarda la reserva antes de contactar a Cloudflare y aplica el mismo límite diario compartido de imágenes. El plazo pasa a 45 segundos; la exclusión de trabajos visuales dura 180 segundos para cubrir también las conexiones de HF.

Un resultado síncrono perdido puede reintentarse después de diez minutos. Se permiten como máximo tres intentos de Cloudflare por imagen y día, incluido el inicial, y nunca se supera el límite diario global configurado. Los fallos y reservas inciertas cuentan; recuperar una imagen no borra esos contadores. Saturación temporal espera dos minutos; salida inválida, cinco. Un agotamiento de cuota confirmado espera su renovación. Los trabajos asíncronos con un identificador válido se consultan en su proveedor; no se vuelven a enviar como si fueran nuevos.

Los errores documentados de Cloudflare se distinguen: 3036 corresponde a la asignación gratuita diaria; 3040 es saturación temporal. Un HTTP 429 aislado no basta para diagnosticar cuota diaria agotada. Un rechazo de contenido no se desvía a otro generador para eludirlo.

Las generaciones iniciales de un carrusel siguen agrupándose, con hasta tres llamadas primarias simultáneas. Se aprovechan los huecos restantes del presupuesto en vez de rechazar el carrusel completo si no caben todas las imágenes. Los respaldos se procesan por separado, sin lanzar todas las solicitudes de GPU a la vez.

## Solicitudes y resultados duraderos

- Cada cambio de proveedor limpia el identificador activo. Un identificador heredado que no corresponde a su proveedor se conserva como diagnóstico privado y se retira del campo activo; nunca se consulta contra el servicio equivocado.
- Una interrupción entre la aceptación del trabajo y la consulta conserva la solicitud existente. Los trabajos de Horde con UUID válido pueden recuperar su estado de cola tras un reinicio.
- Tanto HF como Horde consultan un resultado terminado antes de expirar una solicitud atrasada. Un resultado válido se descarga; no se cancela por el mero paso del tiempo.
- La imagen se guarda antes de marcar el intento primario como terminado. Reiniciar después de ese punto reutiliza la imagen guardada.
- No se regeneran láminas terminadas. Un carrusel sigue sin entregarse hasta estar completo; no se rellena con iconos ni dibujos.

Cada lámina mantiene su próxima comprobación por separado. La siguiente lámina disponible puede avanzar aunque una anterior esté esperando. La cola de noticias considera el aplazamiento y la antigüedad, para que una noticia que sigue esperando no gane siempre a otra lista para empezar.

## Recuperación y mensajes

Los trabajos antiguos con el aviso genérico `quota-notice` se despiertan una sola vez para reconciliarlos con las reglas actuales. Esto solo afecta a formatos todavía en cola, sin archivos entregados ni aprobación final. Las esperas nuevas conservan su fecha de revisión.

La recuperación manual y automática actúa por formato. Una portada aprobada o una entrega incierta de X no autoriza alterarla y tampoco bloquea un TikTok independiente todavía sin entregar. Se conservan todos los archivos y aprobaciones existentes.

Por compatibilidad interna, algunos aplazamientos siguen devolviendo `state=daily-limit`. **Ese campo no prueba agotamiento de una IA**: los consumidores deben usar `waitKind`, `reason` y `retryAt`. Los avisos distinguen:

| waitKind | Significado para el usuario |
| --- | --- |
| internal-cap | Se alcanzó un límite de intentos del bot |
| unconfirmed | Un generador no confirmó el resultado |
| provider-quota | Un proveedor indicó una cuota agotada; no implica que todos lo estén |
| provider-unavailable | Un servicio tarda o no responde |

Se muestra el avance de imágenes y la próxima revisión automática. Un resultado ya listo no vuelve a anunciarse como «generando». Los diagnósticos de carrusel incluyen antigüedad y proveedor para poder comprobar estas decisiones sin mostrar claves.

## Validación

Las pruebas reproducen el identificador cruzado HF/Horde, la pérdida de una respuesta, la competencia entre dos trabajadores por la misma imagen, el límite de reintentos y de presupuesto compartido, los huecos restantes de capacidad, el bloqueo de la primera lámina, la recuperación de un resultado tardío, la clasificación 3036/3040 y la independencia entre formatos. También comprueban conservación de imágenes, ausencia de una segunda entrega y acceso privado a los materiales.

Fuentes primarias:

- [Cloudflare Workers AI: errores 3036, 3040 y tiempos de espera](https://developers.cloudflare.com/workers-ai/platform/errors/).
- [Cloudflare Workers: límites de duración y desconexiones](https://developers.cloudflare.com/workers/platform/limits/).

Las cuotas y la disponibilidad externas siguen perteneciendo a los proveedores. La corrección se centra en recuperación acotada, conservación de resultados y diagnóstico verificable, sin contratar capacidad adicional.
