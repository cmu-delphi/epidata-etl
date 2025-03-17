# Build container images and then pull and run them via DAG

We probably want to be able to run containers at some point. The source tree here can be used to contain some code that we want to containerize and test running via DAG.

Ex. `./wiki`

- This is a bit of code taken from [delphi-epidata here.](https://github.com/cmu-delphi/delphi-epidata/blob/f93f0208fe3d7de45fe72092ed88fadb203d1998/src/acquisition/wiki)

- We try to run it in [Cronicle here.](https://cronicle-prod-01.delphi.cmu.edu/#Schedule?sub=edit_event&id=elgh91xxud6)

It isn't working, but we can still use it as an example of something that isn't a new ETL, or an existing Indicator, that we would like to containerize and run via DAG. Following this pattern, it should be easy enough to containerize other code and run it via DAG.

## The process

For POC purposes we will do the following:

- Isolate some code we want to containerize and put it in this source tree at `src/docker-dags/$the_thing`.
- Add a Dockerfile, requirements.txt, and and/or other necessary files to build a container image for our code.
- Build the image and store it in our local Docker registrly.
- Pull and run the image via DAG.

Keep in mind that in real world usage we'll be hooking up a CI process to build our container images from whatever codebase/repo we need and storing it in our GitHub Packages repo, and then pulling from there. What we are doing locally here in this demo repo is simulating that.

To do this with the existing tools in this repo:

- Run these `just` wrappers:

  ```shell
  just start-astro-all
  just build-wiki-update
  ```

- Run the DAG [here.](http://localhost:8080/dags/test-update-sensor-wiki/grid)

This is a very simple example of using the Docker operator to run a container.

Finally, extrapolating from this exercise, we can imagine building a bunch of other container images from various parts of the delphi-epidata (or other) sources, storing those in our GH Packages repo, and then pulling and running those in Airflow via simple DAG "wrapper".

Use cases might be us

- Transitioning from Cronicle to Airflow a bunch of old stuff we either can't or won't DAG-ify, but that can be containerized and run fairly easily in Airflow.
- Writing simple processes that aren't wroth DAG-ifying but that we want to run in Airflow because it is easier or better or just cooler ;)
