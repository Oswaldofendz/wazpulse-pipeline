# Evaluación de recomendaciones y plan por fases

Se conserva la configuración aprobada como respaldo y todas las variantes nuevas requieren flags explícitos. No se contratan planes, no se ejecutan modelos locales y no se publican pruebas en redes.

| Propuesta | Decisión |
|---|---|
| Prompt compacto, límites únicos, datos separados y dirección por bloque | Aplicar con VIDEO_SCRIPT_V13_ENABLED. Contexto de hasta 2200 caracteres y metadatos role/tone/pauseAfter. |
| JSON Schema estricto en Groq | Compatible con gpt-oss-120b según documentación. Opt-in GROQ_STRUCTURED_OUTPUT_ENABLED, objetos cerrados y validación factual adicional. Un 400 confirmado permite volver al formato anterior. |
| Revisor factual | Mantener el anterior para v12; lista general para v13, siempre temperatura 0. Un formato JSON correcto no prueba veracidad. |
| Etiquetas break/emphasis arbitrarias en Edge | No aplicar: el servicio de consumo limita el SSML. No confundirlo con las capacidades de Azure. |
| Jorge más lento, xml:lang es-MX y recortes conservadores | Probar en una identidad de caché distinta; nunca reemplazar grabaciones aprobadas. |
| Sintetizar cada bloque con variación aleatoria | No activar por defecto: multiplica solicitudes y puede cortar cláusulas. Cualquier ensayo debe ser determinista y por oraciones completas, no por palabras. |
| Clips de 2,5–3 s para todo | Aplicar como tope opcional, no como aceleración, bucle o congelación. Si falta metraje relacionado, usar un gráfico documental. |
| Búsqueda automática de Pexels | Requiere acceso API. Primero puntuar el catálogo ya revisado por frase y evitar sustituciones genéricas. |
| Audio, música y −14 LUFS | Mezcla opcional con cama original y ducking. No afirmar LUFS sin un medidor conforme; registrar RMS y pico medidos. |
| Chatterbox es-MX | El modelo y demo existen y el modelo tiene licencia MIT. Desactivado: la disponibilidad gratuita del servidor y el consumo de GPU deben verificarse antes de conectarlo. No es un respaldo de cuota independiente. |

Orden: (1) prompt/schema y pruebas; (2) perfil de Jorge y pausas; (3) selección visual y montaje; (4) noticia fija, muestras privadas antes/después e informe. Commits por fase. La comparación editorial y auditiva requiere revisión de los resultados, no solo tests.

Fuentes verificadas: [Groq Structured Outputs](https://console.groq.com/docs/structured-outputs), [edge-tts](https://github.com/rany2/edge-tts), [Chatterbox es-MX](https://huggingface.co/ResembleAI/Chatterbox-Multilingual-es-mx-latam).

## Resultado de la implementación y las pruebas

Completado en esta revisión:

1. `src/creator-prompt-v13.js`, `src/groq-structured.js`, `src/editorial-text.js`: instrucciones en system, datos en user, contexto de 2200 caracteres, ejemplo completo, límites coherentes, metadatos de dirección y esquema cerrado opcional. El revisor independiente sigue a temperatura 0.
2. `assets/voice-profiles.js`, `src/edge-speech.js`, `src/speech-edit.js`: Jorge experimental +8%, raíz es-MX, identidad de caché distinta y recortes conservadores. Se mantiene Jorge +20% como configuración aprobada. No se insertan etiquetas SSML arbitrarias ni se trocean palabras.
3. `src/footage-relevance.js`, `assets/resource-footage.js`, `src/motion-videos.js`: pertinencia por frase y una segunda comprobación contra la narración definitiva; una revisión de mantenimiento no equivale a una revisión contable. Los planos rechazados se sustituyen por tarjetas y se limita la generación cara a dos escenas.
4. `src/dynamic-reel-frame.js`, `src/story-reel-render.js`: subtítulos con relleno y contorno alineados, tarjetas sin repetir párrafos, cantidades con unidades y corrección del fallo al liberar una escena sin clip. Portada y codificación siguen a 1080 × 1920, 30 fps.
5. `src/audio-polish.js`, `src/video-production-report.js`: mezcla opcional suave y métricas medidas, sin afirmar LUFS, viralidad ni comprensión semántica. Las primeras muestras cambiaron a Néstor; ahora se registra la voz real y se conserva el motivo del respaldo para nuevas solicitudes.
6. `src/video-lab.js`, `scripts/video-comparison.mjs`: noticia ficticia fija, tres variantes privadas, reutilización de material y recuperación acotada de fallos confirmados. Los diagnósticos de voz respetan el mismo servicio y se cachean por día. Ninguna muestra se envía automáticamente a Telegram ni a redes.

Verificación: 597 tests de la suite completa aprobados; 41 tests pertinentes aprobados tras el último ajuste del diagnóstico. Una codificación real con tres tarjetas y cero clips completó 369 fotogramas sin fallar. Dos muestras nuevas finalizaron en la nube; la variante revisada de 0,5 tiene 37,33 s, 97 palabras, Jorge confirmado y cero claves de clip repetidas.

La muestra final conserva 10 s de metraje y 27,33 s de gráficos: sigue teniendo demasiados gráficos para el objetivo editorial. Es una base de comparación técnica, no una prueba de calidad viral. La media de relevancia existente incluye también puntuaciones de clips descartados; no debe interpretarse como una probabilidad ni como una evaluación perceptiva.

Limitaciones observadas: en estas pruebas el generador terminó usando Cloudflare y el revisor Groq con esquema estricto. Por tanto, las temperaturas 0,3/0,5 no constituyen una comparación controlada del generador de Groq. La muestra anterior no terminó: quedó bloqueada con `motion-render-unconfirmed` tras errores HTTP; no se reiniciaron cuotas ni se presentó como un MP4 válido.

Estado de esta primera revisión: solo el laboratorio privado estaba habilitado. El avance posterior, las opciones activadas en 0.47.4 y sus mediciones están en [Mejora de metraje y consumo](video-progress-2026-12-12.md). El nuevo perfil de Jorge necesita valoración auditiva del propietario antes de sustituir al aprobado.

## Trabajo siguiente, por prioridad

1. Ampliar el catálogo licenciado y buscar por entidades de la frase, con pertinencia y licencia verificadas; evitar que limitar cada plano a tres segundos produzca aún más relleno gráfico. No hay un acceso API de Pexels configurado en esta revisión.
2. Comparar a oído Jorge aprobado frente a la variante, con la misma noticia y voz real confirmada; los campos tone/pauseAfter aún no controlan prosodia por segmento. No se ha verificado perceptivamente la naturalidad.
3. Medir duración de gráficos consecutivos y enriquecerlos con datos documentados, sin fabricar cotizaciones ni tendencias. Añadir una medición de LUFS conforme antes de fijar un objetivo de sonoridad.
4. Valorar un revisor de otro proveedor solo con cuota disponible. Chatterbox permanece desconectado hasta verificar disponibilidad y consumo; comparte GPU con Wan y no constituye una cuota independiente.
