# Offline query cache demo

A task list that keeps showing the last results when the backend is unreachable, marked
"Saved copy from <time>".

The query cache isn't in a released library yet, so build the library first:

```sh
(cd ../../android && ./gradlew publishToMavenLocal)
```

Then, from this folder:

```sh
npm install
npx convex dev                      # leave running; choose a local deployment
npx convex import --table tasks sampleData.jsonl
# The app connects to port 3210. If `convex dev` printed another port, use it as the second one.
adb reverse tcp:3210 tcp:3210
./gradlew :app:installDebug
```

Open the app and wait for "Up to date". Stop `npx convex dev`, force-stop the app and open it
again: the tasks are still there, marked as a saved copy. Start the backend again and the label
returns to "Up to date".
