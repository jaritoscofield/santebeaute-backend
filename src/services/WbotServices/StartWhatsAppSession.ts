import { initWASocket } from "../../libs/wbot";
import Whatsapp from "../../models/Whatsapp";
import { wbotMessageListener } from "./wbotMessageListener";
import { getIO } from "../../libs/socket";
import wbotMonitor from "./wbotMonitor";
import logger from "../../utils/logger";
import * as Sentry from "@sentry/node";

export const StartWhatsAppSession = async (
  whatsapp: Whatsapp,
  companyId: number
): Promise<void> => {
  await whatsapp.update({ status: "OPENING" });

  const io = getIO();
  io.of(String(companyId))
    .emit(`company-${companyId}-whatsappSession`, {
      action: "update",
      session: whatsapp
    });

  try {
    const wbot = await initWASocket(whatsapp);
   
    if (wbot.id) {
      // Aguardar um pouco para garantir que a sessão está completamente pronta
      await new Promise(resolve => setTimeout(resolve, 3000));
      
      // Verificar se a sessão ainda está válida antes de ativar o listener
      if (wbot && wbot.id) {
        logger.info(`Activating message listener for WhatsApp ${whatsapp.name} (ID: ${whatsapp.id})`);
        wbotMessageListener(wbot, companyId);
        wbotMonitor(wbot, whatsapp, companyId);
        logger.info(`Message listener activated for WhatsApp ${whatsapp.name} (ID: ${whatsapp.id})`);
      } else {
        logger.error(`WhatsApp session not valid after initialization: ${whatsapp.name} (ID: ${whatsapp.id})`);
      }
    }
  } catch (err) {
    Sentry.captureException(err);
    logger.error(err);
  }
};
