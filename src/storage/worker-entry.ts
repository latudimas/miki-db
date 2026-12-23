import { attachWorkerHandler, type WorkerPortLike } from "./worker";

attachWorkerHandler(globalThis as unknown as WorkerPortLike);
