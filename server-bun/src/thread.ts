// What reader and writer threads start with (--readers, --writer-thread).
import { app } from "./demo/app";
import { benchApp } from "./demo/bench";
import { runThread } from "./pbsync/thread";

runThread({ demo: app, bench: benchApp });
