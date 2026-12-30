import { findActiveServerAdapter, isShippedServerAdapter } from "../adapters/registry.js";
import { isConversationAdapter } from "./conversation-continuation.js";

/**
 * Whether a person's new turn on this adapter starts a conversation turn, in
 * which the agent checks earlier actions, instead of repeating one action.
 *
 * An installed external adapter declares it with `sessionCodec`: it keeps a
 * conversation session, like the built-in local agents. Adapters shipped with
 * Paperclip keep their fixed classification, so a process or webhook is never a conversation.
 * An adapter whose work runs on another host leaves no process that this server
 * can prove stopped, so it does not qualify.
 *
 * This is only for turns that a person requests. It does not stop anything and
 * proves no stop: the caller must still verify the previous process and leases.
 */
export function acceptsConversationTurn(adapterType: string): boolean {
  if (isConversationAdapter(adapterType)) return true;
  const adapter = findActiveServerAdapter(adapterType);
  return adapter !== null && !isShippedServerAdapter(adapter)
    && adapter.sessionCodec !== undefined && adapter.startsNoHostProcess !== true;
}
