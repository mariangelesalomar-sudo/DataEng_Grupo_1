# Presentación del TPI

Una sola página HTML: [index.html](index.html). Dura unos 20 minutos y la presentamos los cuatro, con dos turnos de unos 2:30 cada uno.

## Cómo abrirla

Abrir `index.html` con doble clic. Trae adentro las capturas, la letra y los sonidos, así que anda en Windows, Mac o Linux, sin internet y aunque se copie solo ese archivo (por ejemplo, en un pendrive).

1. Arranca en la pantalla **Despegar**: de noche, con la pista iluminada, llovizna y la tormenta armándose en el horizonte, sin número de slide. Se puede dejar puesta en el proyector mientras nos acomodamos, sin adelantar nada de la apertura.
2. Apretar **F** para pantalla completa. Ahí arranca el motor en marcha, de fondo (el navegador no deja sonar nada antes de la primera tecla).
3. Apretar **espacio** (o clic en Despegar): el motor sube a despegue, el avión carretea, se eleva y entra en las nubes. Un relámpago abre la apertura, que sigue con la tormenta.
4. Avanzar con → o espacio.

La letra es Bahnschrift, que viene con Windows. En otras compus se usa Barlow, que es muy parecida y viaja dentro del archivo (licencia OFL, copiada al final del `<head>`).

## Teclas

| Tecla | Qué hace |
|---|---|
| → o espacio | siguiente slide (o clic en la slide) |
| ← | slide anterior |
| **N** | muestra el speech de la slide que está en pantalla |
| **G** | guion completo, separado por orador, para ensayar |
| **T** | cronómetro |
| **F** | pantalla completa |
| **M** | sonido sí / no |
| **A** | animaciones sí / no (por si la compu o el proyector andan lentos) |
| **R** | repite la animación de la slide (lluvia, tormenta, el Job) |
| **L** | puntero láser. Con el láser prendido, el clic no cambia de slide |
| clic en una captura | la amplía; otro clic acerca a ese punto; cualquier tecla la cierra |
| **?** | ayuda |

- **Para imprimir el guion:** apretar G y después Ctrl+P.
- **Para el PDF de las slides:** hacer Ctrl+P con las slides en pantalla y elegir "Guardar como PDF". Sale sin animaciones.

## Quién habla y cuándo

| Turno | Quién | Slides | Tema |
|---|---|---|---|
| 1 | Juani | 1 a 4 | Apertura (Atlanta, vuelo real del 27/6/2015), el problema y el mapa |
| 2 | Judith | 5 y 6 | Infraestructura y Unity Catalog |
| 3 | Fede | 7 y 8 | Bronze y la API del clima |
| 4 | Mariángeles | 9 a 11 | Silver de vuelos, octubre y calidad |
| 5 | Fede | 12 a 14 | Cruce vuelo y clima, horario de verano, feriados |
| 6 | Mariángeles | 15 a 17 | Gold A y las 3 consultas |
| 7 | Juani | 18 a 21 | Dashboard en vivo, Gold B: sin trampa y partición temporal |
| 8 | Judith | 22 a 24 | El Job, la repair run y el cierre |

- Abajo a la izquierda de cada slide dice quién habla, al lado del cartel de cinturones.
- En la última slide de cada turno aparece un cartel amarillo con el próximo orador y su tema: es el pie para pasar la palabra.
- En cada cambio de orador suena el "ding" de cabina y se enciende el cartel de cinturones. La primera vez que habla cada uno (Judith, Fede y Mariángeles) aparece además el cartel grande "Abróchense los cinturones" con su nombre.

## Antes de presentar

- **Slide 18, dashboard en vivo:** dejar abierto en otra pestaña Databricks, Dashboards, "TPI Vuelos 2015 (Grupo 1)". El warehouse se apaga a los 5 minutos sin uso; si se apagó, la primera página tarda unos segundos.
- **Slide 23:** falta el costo de la corrida. Está marcado en rojo. Las duraciones ya son las reales del 16/12 (corrida completa 6 min 24 s, reparación 4 min 41 s).
- **Slides 22 y 23:** el Job y la repair run son animaciones con los tiempos comprimidos. Las tareas y dependencias son las de `databricks.yml`, y la reparación sigue la prueba de `docs/repair_run.md`. La captura de la slide 22 es la corrida real, con las 11 tareas en verde.
- **Para cambiar un texto:** buscar el título de la slide en `index.html`. El speech de cada slide está dentro de su `<aside class="notes">`.
