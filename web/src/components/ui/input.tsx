import type { InputHTMLAttributes } from 'react'
import { cn } from '../../lib/utils.ts'

function Input({ className, type, ...props }: InputHTMLAttributes<HTMLInputElement>) {
  return (
    <input
      type={type}
      className={cn(
        'flex h-11 w-full rounded-xl border border-line bg-paper px-3 text-base text-ink outline-none placeholder:text-ink-soft/70 focus-visible:border-copper focus-visible:ring-2 focus-visible:ring-copper/30',
        className,
      )}
      {...props}
    />
  )
}

export { Input }
