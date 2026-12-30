// Reader and writer threads of the tests' servers.
import { runThread } from "../src/pbsync/thread";
import { extras, testApp } from "./apps";

runThread(Object.fromEntries(Object.entries(extras).map(([name, e]) => [name, testApp(e)])));
