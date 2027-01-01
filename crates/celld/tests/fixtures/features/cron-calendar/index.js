// Logs every cron run, with the expression and the minute it was for.
export default {
  async fetch() {
    return new Response("ok\n");
  },

  async scheduled(controller) {
    console.log(`cron ${controller.scheduledTime} ${controller.cron}`);
  },
};
