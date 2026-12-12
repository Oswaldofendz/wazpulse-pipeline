# Plan de acción para vídeos · actualizado el 12/12/2026

Objetivo: una explicación natural, planos relacionados con cada frase y movimiento visible. Se mantiene Jorge con el ajuste aprobado. Producción en la nube y sin contratar planes.

| Orden | Trabajo | Resultado comprobado | Estado |
|---|---|---|---|
| 1 | Conectar un respaldo de guiones | Groq guardado como secreto, cuenta Free verificada y respuestas HTTP 200 desde el Worker. Ruta Groq → Cloudflare | Completado |
| 2 | Corregir la selección de planos | Se permite repetir un tema con tomas diferentes. Una caída de mercado no fuerza servidores; SpaceX no implica lanzamiento; solar y petróleo se distinguen | Completado y probado |
| 3 | Ampliar el metraje reutilizable | Seis recursos añadidos y revisados: cuentas, documentos, puerto, refinería y dos instalaciones solares. Catálogo de 17 clips con procedencia y licencia | Completado para estos temas; ampliar según las noticias |
| 4 | Mejorar la fidelidad y redacción | Política v12, evidencias sin fragmentar EE.UU., acusaciones preservadas y segunda revisión factual. Los rechazos conservan el motivo para corregir el texto | Desplegado; evaluación de muestras en curso |
| 5 | Medir y pulir el montaje | Se guarda duración, voz, planos, fotogramas y proporción real de metraje frente a gráficos en cada nueva composición | Comprobado en un render nuevo de 32,1 s; revisión editorial pendiente |
| 6 | Validar tres temas distintos | Revisar archivos finales de mercado, empresa/tecnología y contexto económico, incluida su narración completa | Pendiente; no se da por superado con pruebas de código |

## Comprobaciones de esta etapa

- Versión 0.45.2, 585 pruebas superadas. Se conserva la voz edge-jorge-flow-es-mx y news-flow-v3.
- Se corrigió una opción de redirección incompatible con la fecha de compatibilidad del Worker. Se prueba la construcción de la petición en un runtime Workers antiguo; el éxito de la conexión se comprueba por separado en producción.
- Una respuesta de guion inválida ya no se confunde con una cuota agotada ni abre un bloqueo global de Groq. Si falla la revisión por disponibilidad, el candidato se conserva y se retoma solo su revisión.
- La revisión factual rechazó en pruebas reales consecuencias e investigaciones que el extracto de NVIDIA no respaldaba. Esto prueba el rechazo de esos ejemplos, no una garantía de ausencia de errores.
- La cola puede migrar trabajos antiguos a un catálogo nuevo sin otro clic. Mantiene audio y clips terminados, entregas y solicitudes externas aceptadas; no reinicia cuotas. Dos vídeos de la cola se reanudaron automáticamente. El primero completó sus cinco clips y se montó y entregó como borrador en Telegram: 32,1 s, 1080 × 1920, 30 fps, voz Jorge, 737 fotogramas de origen y 77 % de metraje real (24,57 s) frente a 7,53 s de gráficos. Hay turnos alternos para clips nativos y trabajo general, de modo que un grupo de solicitudes GPU bloqueadas no retrase cada plano disponible.
- Los seis clips nuevos se codificaron y revisaron en vertical, con 125–150 fotogramas de origen por fragmento de cinco segundos. No se guardan los vídeos binarios en Git.

## Siguiente trabajo, en orden

1. Corregir la portada genérica y ampliar metraje específico de aviación y pagos. Se inspeccionaron nueve momentos del archivo de 32,1 s: el encuadre y los subtítulos se ven completos, pero predominan oficinas y calculadoras, faltan sujetos concretos en la portada y las tarjetas repiten demasiado la narración. No se realizó una valoración auditiva de la voz. La verificación técnica del archivo no certifica el guion antiguo.
2. Reescribir las narraciones antiguas que aún añaden afirmaciones no documentadas. En la de Ryanair se detectó una comparación anual sin respaldo; la locución ya grabada requiere una edición revisada, no solo cambiar el rótulo. Conservar su audio original y sus escenas útiles.
3. Completar las otras dos muestras y comparar claridad de apertura, variedad de frases y resolución del tema. Ajustar los fallos observados antes de ampliar producción.
4. Ampliar recursos por necesidades reales: aerolíneas, baterías, almacenamiento energético y espacio. No sustituir esos temas por bancos de servidores para cubrir huecos.
5. Tras publicar piezas aprobadas, medir retención, finalización, guardados y compartidos. Sin esas métricas no se puede afirmar que un formato sea viral.

Duración de referencia: 25–45 segundos cuando existen hechos suficientes. Un extracto corto no se alarga con conclusiones inventadas. Primero se intenta recuperar el artículo público. Los gráficos no inventan cotizaciones ni relaciones causales.

Groq es una bolsa independiente de texto; no genera los clips. Sus límites son compartidos por la organización. Los dos servicios Wan comparten ZeroGPU, y el montaje consume recursos de navegador aunque use metraje gratuito. El respaldo reduce bloqueos; no convierte los servicios gratuitos en ilimitados.

Referencias de diseño: [TikTok Creative Codes](https://ads.tiktok.com/business/en/creative-codes), sobre estructura, formato vertical, movimiento y zonas libres para la interfaz. Son orientaciones creativas, originalmente publicitarias; no prueban viralidad de una noticia.

Recursos solares revisados: [Kindel Media](https://www.pexels.com/video/aerial-footage-of-solar-panels-on-a-rooftop-9790190/) y [Braeson Holland](https://www.pexels.com/video/aerial-footage-of-a-solar-panels-8851165/), bajo [licencia Pexels](https://www.pexels.com/license/). Todos los demás autores y enlaces constan en el catálogo.

Despliegue verificado: 0.45.2, identificador 04bffca3-c08c-44b3-8186-c438aea4b8c8. Código respaldado en recovery/free-editorial. Las locuciones antiguas se conservan; la nueva revisión factual se aplica a los guiones generados con la política v12.
