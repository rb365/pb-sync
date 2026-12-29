/** An error whose code and message reach the client. Anything else thrown is "internal error". */
export class AppError extends Error {
  constructor(readonly code: string, message: string) {
    super(message);
  }
}

export const forbidden = (message: string) => new AppError("forbidden", message);
export const badRequest = (message: string) => new AppError("bad_request", message);
export const notFound = (what: string) => new AppError("not_found", "no such " + what);
export const internal = () => new AppError("internal", "internal error");
