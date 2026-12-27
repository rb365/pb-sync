import { Mongo } from 'meteor/mongo';

// String _ids equal to the seed ids in PLAN.md ("Schema and seed").
export const Workspaces = new Mongo.Collection('workspaces');
export const Conversations = new Mongo.Collection('conversations');
export const Messages = new Mongo.Collection('messages');
