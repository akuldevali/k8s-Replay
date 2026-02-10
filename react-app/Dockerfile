FROM node:22-alpine
RUN npm install -g serve@14
WORKDIR /app
COPY index.html .
EXPOSE 3000
CMD ["serve", "-s", ".", "-l", "3000", "--no-clipboard"]
