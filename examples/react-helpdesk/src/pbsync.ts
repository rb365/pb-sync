// The app's typed hooks and its login, for the other files to import.
import { createAuth } from "pbsync/auth";
import { createHooks, useAuth as useAnyAuth } from "pbsync/react";
import type { Schema } from "./pbsync.gen";

export interface User {
  id: string;
  name: string;
  email: string;
}

export const auth = createAuth<User>();
export const useAuth = () => useAnyAuth<User>();
export const { useQuery, useMethod, usePresence, useStatus } = createHooks<Schema>();

export type { Schema };
