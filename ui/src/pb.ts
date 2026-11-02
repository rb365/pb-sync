import PocketBase from 'pocketbase'

export const pb = new PocketBase(window.location.origin)

export type AuthResult = { ok: true } | { ok: false; message: string }

function messageOf(err: unknown): string {
  if (err && typeof err === 'object' && 'message' in err && typeof err.message === 'string') {
    return err.message
  }
  return 'PocketBase refused that request.'
}

export async function signIn(email: string, password: string): Promise<AuthResult> {
  try {
    await pb.collection('users').authWithPassword(email, password)
    return { ok: true }
  } catch (err) {
    return { ok: false, message: messageOf(err) }
  }
}

export async function signUp(email: string, password: string): Promise<AuthResult> {
  try {
    await pb.collection('users').create({
      email,
      password,
      passwordConfirm: password,
    })
    await pb.collection('users').authWithPassword(email, password)
    return { ok: true }
  } catch (err) {
    return { ok: false, message: messageOf(err) }
  }
}

export async function createPrivateDoc(name: string): Promise<AuthResult> {
  const id = pb.authStore.record?.id
  if (!id) return { ok: false, message: 'Sign in before creating a private room.' }
  try {
    await pb.collection('documents').create({
      name,
      public: false,
      owner: id,
      writers: [id],
      readers: [],
    })
    return { ok: true }
  } catch (err) {
    return { ok: false, message: messageOf(err) }
  }
}
