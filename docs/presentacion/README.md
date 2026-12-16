# Presentación del TPI

Una sola página HTML: [index.html](index.html). Dura unos 20 minutos y la presentamos los cuatro, con dos turnos de unos 2:30 cada uno.

## Cómo abrirla

1. Hacer `git pull` en la copia del repo.
2. Abrir `docs/presentacion/index.html` con doble clic. Las capturas se cargan desde `docs/img/`, así que hay que abrirla desde el repo y no copiar solo el HTML.
3. Apretar **F** para pantalla completa.

Funciona sin internet. La letra es Bahnschrift, que viene con Windows. En una Mac se ve con otra letra parecida.

## Teclas

| Tecla | Qué hace |
|---|---|
| → o espacio | siguiente slide (o clic) |
| ← | slide anterior |
| **N** | muestra el speech de la slide que está en pantalla |
| **G** | guion completo, separado por orador, para ensayar |
| **T** | cronómetro |
| **?** | ayuda |

- **Para imprimir el guion:** apretar G y después Ctrl+P.
- **Para el PDF de las slides:** hacer Ctrl+P con las slides en pantalla y elegir "Guardar como PDF".

## Quién habla y cuándo

| Turno | Quién | Slides | Tema |
|---|---|---|---|
| 1 | Juani | 1 a 3 | El problema y el mapa |
| 2 | Judith | 4 y 5 | Infraestructura y Unity Catalog |
| 3 | Fede | 6 y 7 | Bronze y la API del clima |
| 4 | Mariángeles | 8 a 10 | Silver de vuelos, octubre y calidad |
| 5 | Fede | 11 a 13 | Cruce vuelo y clima, horario de verano, feriados |
| 6 | Mariángeles | 14 a 16 | Gold A y las 3 consultas |
| 7 | Juani | 17 a 19 | Gold B: sin trampa y partición temporal |
| 8 | Judith | 20 a 22 | El Job, la repair run y el cierre |

Abajo a la izquierda de cada slide dice quién habla. En la última slide de cada turno aparece un cartel amarillo con el próximo orador y su tema: es el pie para pasar la palabra.

## Antes de presentar

- **Slide 21:** falta la captura de la corrida fallida y su repair run, y la duración y el costo de la corrida completa. Están marcados en rojo.
- **El DAG de la slide 20** es anterior a las tareas de feriados. Si hay una captura nueva, reemplazar `docs/img/job_dag.png`.
- **Para cambiar un texto:** buscar el título de la slide en `index.html`. El speech de cada slide está dentro de su `<aside class="notes">`.
