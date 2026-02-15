package jaeryang.practice.emailsendconsumer;

import tools.jackson.databind.ObjectMapper;

public record EmailSendMessage(
	String from,
	String to,
	String subject,
	String body
) {
	public static EmailSendMessage fromJson(String json) {
		return new ObjectMapper().readValue(json, EmailSendMessage.class);
	}
}
