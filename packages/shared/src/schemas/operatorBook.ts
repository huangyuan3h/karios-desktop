import { z } from 'zod';

/** One homeport M30 instruction. Stale books keep the row and may withhold it. */
export const OperatorBookOrderSchema = z.object({
  symbol: z.string(),
  side: z.enum(['BUY', 'SELL']),
  pct: z.number().nullable(),
  lots: z.number().int().nullable(),
  deadline: z.string(),
  reasonCode: z.string(),
});
export type OperatorBookOrder = z.infer<typeof OperatorBookOrderSchema>;

/** Latest NAV for one scoreboard column. Not an order. */
export const OperatorBookNavSchema = z.object({
  nav: z.number().nullable(),
  date: z.string().nullable(),
});
export type OperatorBookNav = z.infer<typeof OperatorBookNavSchema>;

export const OperatorBookScoreboardSchema = z.object({
  live: OperatorBookNavSchema,
  followM30: OperatorBookNavSchema,
  twoState: OperatorBookNavSchema,
  harbor: OperatorBookNavSchema,
  h2a25: OperatorBookNavSchema,
  regimeTarget: z.object({
    target: z.string().nullable(),
    state: z.string().nullable(),
    label: z.string().nullable(),
  }),
});
export type OperatorBookScoreboard = z.infer<typeof OperatorBookScoreboardSchema>;

const ChainItemSchema = z.object({
  ok: z.boolean(),
  detail: z.string(),
});

/** Close-chain health. A failed item does not delete `orders`. */
export const OperatorBookHealthSchema = z
  .object({
    panel1430: ChainItemSchema.extend({
      date: z.string().nullable(),
      coverage: z.number().nullable(),
      minCoverage: z.number(),
    }),
    pool: ChainItemSchema.extend({
      skipped: z.boolean(),
      applied: z.boolean(),
    }),
    parking: ChainItemSchema.extend({
      aligned: z.boolean(),
    }),
    paperLog: ChainItemSchema.extend({
      date: z.string().nullable(),
    }),
  })
  .strict();
export type OperatorBookHealth = z.infer<typeof OperatorBookHealthSchema>;

export const OperatorBookSchema = z.object({
  ok: z.boolean(),
  book: z.literal('homeport_m30'),
  asOf: z.string(),
  fresh: z.boolean(),
  action: z.enum(['not_ready', 'no_adjustment', 'pending']).optional(),
  idleReason: z.string().nullable(),
  orders: z.array(OperatorBookOrderSchema),
  executable: z.array(OperatorBookOrderSchema).optional(),
  withheld: z
    .object({
      reason: z.string().nullable(),
      orders: z.array(OperatorBookOrderSchema),
    })
    .optional(),
  context: z
    .object({
      judgmentBrief: z.string(),
      decisionContract: z.string(),
      decisionLog: z.string(),
      note: z.string(),
    })
    .passthrough()
    .optional(),
  scoreboard: OperatorBookScoreboardSchema,
  nextReview: z.enum(['2026-12-15', '2027-02-15', '2027-05-15']),
  health: OperatorBookHealthSchema,
});
export type OperatorBook = z.infer<typeof OperatorBookSchema>;

export const OperatorBookConfirmSchema = z.object({
  ok: z.boolean(),
  book: z.literal('homeport_m30'),
  tradeDate: z.string(),
  decision: z.enum(['confirmed', 'amended', 'deferred', 'rejected']),
  confirmId: z.number().int().nullable().optional(),
  choice: z.object({
    date: z.string(),
    liveNav: z.number(),
    followM30Nav: z.number(),
    twoStateNav: z.number(),
    harborNav: z.number(),
    h2a25Nav: z.number(),
    note: z.string(),
  }),
});
export type OperatorBookConfirm = z.infer<typeof OperatorBookConfirmSchema>;
